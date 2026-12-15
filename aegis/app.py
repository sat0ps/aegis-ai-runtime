"""Single-process reference gateway. No prompts or completions are logged."""
import asyncio
import hmac
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from aegis.resilience import CircuitBreaker
from aegis.drain import DrainController, DrainMiddleware
from aegis.health import ModelHealth
from aegis.providers import Message, Provider, ProviderAdapter, ProviderRequest, OpenAIAdapter
from aegis.errors import ErrorEnvelope, GatewayError, install_error_handlers
from aegis.contracts import ProviderProtocolError, validate_completion, validated_sse
from aegis.lifecycle import Admission, BoundedStream, ResponseTooLarge, bounded_bytes, close_response
from pydantic import BaseModel, Field

log = logging.getLogger('aegis.audit')

@dataclass(frozen=True)
class Tenant:
    name: str
    private_only: bool
    concurrency: int = 2

class Completion(BaseModel):
    model: Literal['engineering-assistant']
    messages: list[Message] = Field(min_length=1, max_length=32)
    classification: Literal['internal', 'public'] = 'internal'
    stream: bool = False
    max_tokens: int = Field(default=128, ge=1, le=512)


def create_app(*, providers=None, tenants=None, transport=None, request_timeout=30.0,
               global_limit=32, response_limit=1_048_576, stream_limit=4_194_304,
               breaker_threshold=3, breaker_cooldown=15.0, max_attempts=3, breaker_clock=time.monotonic,
               adapter_factory=OpenAIAdapter, drain_timeout=10.0, cancel_grace=1.0,
               drain_key=None, active_health=False, probe_interval=15.0,
               probe_timeout=2.0, probe_max_age=45.0, probe_clock=time.monotonic):
    if max_attempts < 1:
        raise ValueError('Attempt budget must be positive')
    if request_timeout <= 0 or response_limit < 1 or stream_limit < 1:
        raise ValueError('Deadline and response limits must be positive')
    providers = tuple(providers if providers is not None else [
        Provider('local', os.getenv('LOCAL_URL', 'http://127.0.0.1:8080/v1'), os.getenv('LOCAL_MODEL', 'local'), True, os.getenv('LOCAL_KEY', '')),
        *([Provider('cloud', os.environ['CLOUD_URL'], os.getenv('CLOUD_MODEL', 'cloud'), False, os.getenv('CLOUD_KEY', ''))] if os.getenv('CLOUD_URL') else [])])
    if tenants is None:
        tenants = {}
        for env, tenant in [('AEGIS_PRIVATE_KEY', Tenant('private-team', True)), ('AEGIS_PUBLIC_KEY', Tenant('public-team', False))]:
            if key := os.getenv(env):
                if key in tenants:
                    raise ValueError('Tenant keys must be distinct')
                tenants[key] = tenant
    if len({p.name for p in providers}) != len(providers):
        raise ValueError('Provider names must be unique')
    # Preserve order within each trust tier, regardless of configured order.
    providers = tuple(sorted(providers, key=lambda p: not p.private))
    adapters: dict[str, ProviderAdapter] = {p.name: adapter_factory(p) for p in providers}
    circuits = {p.name: CircuitBreaker(breaker_threshold, breaker_cooldown, breaker_clock) for p in providers}
    tenant_limits = {}
    for tenant in tenants.values():
        if tenant.name in tenant_limits and tenant_limits[tenant.name] != tenant.concurrency:
            raise ValueError('Conflicting concurrency limits for tenant')
        tenant_limits[tenant.name] = tenant.concurrency
    admission = Admission(tenant_limits, global_limit)
    drain = DrainController(drain_timeout, cancel_grace)
    drain_key = drain_key if drain_key is not None else os.getenv('AEGIS_DRAIN_KEY', '')
    if drain_key and (len(drain_key) < 32 or not drain_key.isascii() or any(c.isspace() for c in drain_key)):
        raise ValueError('Drain key must be at least 32 ASCII characters without whitespace')
    if drain_key and drain_key in tenants:
        raise ValueError('Drain key must differ from tenant keys')
    active_health = active_health or os.getenv('AEGIS_ACTIVE_HEALTH') == '1'
    model_health = ModelHealth(providers, interval=probe_interval, timeout=probe_timeout,
                               max_age=probe_max_age, clock=probe_clock) if active_health else None
    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(20.0, connect=3.0), follow_redirects=False, limits=httpx.Limits(max_connections=32, max_keepalive_connections=16), trust_env=False) as client:
            app.state.client = client
            if not drain.tasks:
                drain.accepting = True
            probe_task = None
            try:
                if model_health is not None:
                    await model_health.probe_once(client)
                    probe_task = asyncio.create_task(model_health.run(client))
                yield
            finally:
                drain.begin()
                if probe_task is not None:
                    probe_task.cancel()
                    await asyncio.gather(probe_task, return_exceptions=True)
                remaining = await drain.stop()
                if remaining:
                    log.warning('Drain cancellation grace expired with %d tasks remaining', remaining)
    app = FastAPI(title='Aegis reference gateway', version='0.1.0', lifespan=lifespan)

    app.state.drain = drain
    app.state.model_health = model_health
    app.add_middleware(DrainMiddleware, controller=drain)
    install_error_handlers(app)

    def identity(request):
        supplied = request.headers.get('authorization', '').encode('utf-8')
        for key, tenant in tenants.items():
            if hmac.compare_digest(supplied, ('Bearer ' + key).encode('utf-8')):
                return tenant
        raise GatewayError(401, 'invalid_credentials', 'Invalid credentials', headers={'WWW-Authenticate': 'Bearer'})

    def audit(request_id, tenant, provider, outcome, started):
        log.info(json.dumps({'request_id': request_id, 'tenant': tenant.name, 'provider': provider, 'outcome': outcome, 'elapsed_ms': round((time.monotonic()-started)*1000, 2)}))

    @app.get('/healthz')
    async def health():
        return {'status': 'alive'}

    @app.get('/readyz')
    async def ready():
        # This reports admission/routing readiness, not proof that inference works.
        # Permit a recovery trial after cooldown; otherwise readiness would block it.
        eligible = drain.accepting and any(p.private and circuits[p.name].available()
                                          and (model_health is None or model_health.usable(p.name))
                                          for p in providers)
        return JSONResponse({'status': 'routing_ready' if eligible else 'routing_unavailable'},
                            status_code=200 if eligible else 503)

    @app.get('/v1/provider-health')
    async def provider_health(request: Request, classification: Literal['internal', 'public'] = 'internal'):
        tenant = identity(request)
        return {'providers': [
            {'name': p.name, **circuits[p.name].snapshot(),
             'model_list_status': model_health.status(p.name) if model_health else 'disabled'} for p in providers
            if p.private or (not tenant.private_only and classification == 'public')
        ], 'source': 'passive_request_observations',
            'model_check': 'active_model_list' if model_health else 'disabled'}

    if drain_key:
        @app.post('/-/drain', include_in_schema=False)
        async def operator_drain(request: Request):
            supplied = request.headers.get('authorization', '').encode('utf-8')
            expected = ('Bearer ' + drain_key).encode('ascii')
            if not hmac.compare_digest(supplied, expected):
                raise GatewayError(401, 'invalid_credentials', 'Invalid credentials',
                                   headers={'WWW-Authenticate': 'Bearer'})
            remaining = await drain.stop()
            return JSONResponse({'status': 'drained' if not remaining else 'drain_incomplete',
                                 'remaining': remaining}, status_code=200 if not remaining else 503)

    @app.post('/v1/chat/completions', responses={status: {'model': ErrorEnvelope} for status in (401, 422, 429, 502, 503, 504)})
    async def chat(body: Completion, request: Request):
        tenant = identity(request)
        allowed = [p for p in providers if p.private or (not tenant.private_only and body.classification == 'public')]
        if not allowed:
            raise GatewayError(503, 'no_eligible_provider', 'No eligible provider')
        request_id = request.state.request_id
        started = time.monotonic()
        deadline = asyncio.get_running_loop().time() + request_timeout
        release = admission.acquire(tenant.name)
        if release is None:
            raise GatewayError(429, 'capacity_exhausted', 'Concurrency limit reached', headers={'Retry-After':'1'})
        provider_request = ProviderRequest(model=body.model, messages=body.messages,
                                           stream=body.stream, max_tokens=body.max_tokens)
        handed_off = False
        try:
            async with asyncio.timeout_at(deadline):
                attempts = 0
                for p in allowed:
                    if attempts >= max_attempts:
                        break
                    if model_health is not None and not model_health.usable(p.name):
                        audit(request_id, tenant, p.name, 'model_check_skip', started)
                        continue
                    circuit = circuits[p.name]
                    trial = circuit.acquire()
                    if trial is None:
                        audit(request_id, tenant, p.name, 'circuit_skip', started)
                        continue
                    attempts += 1
                    outcome = 'neutral'
                    stream_owns_trial = False
                    upstream = None
                    try:
                        # Stream both response types so a large JSON body is never
                        # eagerly buffered by the HTTP client.
                        upstream = await adapters[p.name].open(app.state.client, provider_request)
                        if upstream.status_code in (429, 500, 502, 503, 504):
                            outcome = 'failure'
                            audit(request_id, tenant, p.name, 'retryable_status', started)
                            continue
                        if upstream.status_code != 200:
                            if upstream.status_code >= 500:
                                outcome = 'failure'
                            audit(request_id, tenant, p.name, 'rejected', started)
                            raise GatewayError(502, 'provider_rejected', 'Provider rejected request')
                        if body.stream:
                            if upstream.headers.get('content-type','').split(';', 1)[0].strip().lower() != 'text/event-stream':
                                outcome = 'failure'
                                raise GatewayError(502, 'provider_protocol_error', 'Invalid stream content type')

                            def stream_audit(event, provider=p, cb=circuit, ticket=trial):
                                # Downstream cancellation/deadline is ambiguous; do not
                                # count it as provider failure or certify recovery.
                                result = ('success' if event == 'stream_closed'
                                          else 'failure' if event == 'upstream_stream_error'
                                          else 'neutral')
                                cb.finish(ticket, result)
                                audit(request_id, tenant, provider.name, event, started)

                            response = BoundedStream(
                                upstream, deadline=deadline, limit=stream_limit, release=release,
                                audit=stream_audit,
                                transform=lambda chunks: validated_sse(chunks, body.model),
                                media_type='text/event-stream',
                                headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
                            upstream = None
                            handed_off = True
                            stream_owns_trial = True
                            return response
                        raw = bytearray()
                        async for chunk in bounded_bytes(upstream, response_limit):
                            raw.extend(chunk)
                        try:
                            data = validate_completion(raw, body.model)
                        except ProviderProtocolError:
                            outcome = 'failure'
                            raise GatewayError(502, 'provider_protocol_error', 'Invalid provider response')
                        outcome = 'success'
                        audit(request_id, tenant, p.name, 'completed', started)
                        return JSONResponse(data, headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
                    except ResponseTooLarge:
                        outcome = 'failure'
                        audit(request_id, tenant, p.name, 'response_limit', started)
                        raise GatewayError(502, 'provider_response_limit', 'Provider response exceeded limit')
                    except httpx.RequestError:
                        outcome = 'failure'
                        audit(request_id, tenant, p.name, 'transport_error', started)
                        continue
                    finally:
                        try:
                            if upstream is not None:
                                await close_response(upstream)
                        finally:
                            if not stream_owns_trial:
                                circuit.finish(trial, outcome)
                raise GatewayError(503, 'providers_unavailable', 'Eligible providers unavailable')
        except TimeoutError:
            audit(request_id, tenant, None, 'request_deadline', started)
            raise GatewayError(504, 'deadline_exceeded', 'Gateway request deadline exceeded')
        finally:
            if not handed_off:
                release()
    return app

app = create_app()
