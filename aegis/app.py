"""Single-process reference gateway. No prompts or completions are logged."""
import asyncio
import hmac
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from aegis.lifecycle import Admission, BoundedStream, ResponseTooLarge, bounded_bytes, close_response
from pydantic import BaseModel, Field

log = logging.getLogger('aegis.audit')

@dataclass(frozen=True)
class Tenant:
    name: str
    private_only: bool
    concurrency: int = 2

@dataclass(frozen=True)
class Provider:
    name: str
    url: str
    model: str
    private: bool
    key: str = ''

class Message(BaseModel):
    role: Literal['system', 'user', 'assistant']
    content: str = Field(min_length=1, max_length=16000)

class Completion(BaseModel):
    model: Literal['engineering-assistant']
    messages: list[Message] = Field(min_length=1, max_length=32)
    classification: Literal['internal', 'public'] = 'internal'
    stream: bool = False
    max_tokens: int = Field(default=128, ge=1, le=512)


def create_app(*, providers=None, tenants=None, transport=None, request_timeout=30.0,
               global_limit=32, response_limit=1_048_576, stream_limit=4_194_304):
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
    tenant_limits = {}
    for tenant in tenants.values():
        if tenant.name in tenant_limits and tenant_limits[tenant.name] != tenant.concurrency:
            raise ValueError('Conflicting concurrency limits for tenant')
        tenant_limits[tenant.name] = tenant.concurrency
    admission = Admission(tenant_limits, global_limit)
    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(20.0, connect=3.0), follow_redirects=False, limits=httpx.Limits(max_connections=32, max_keepalive_connections=16), trust_env=False) as client:
            app.state.client = client
            yield
    app = FastAPI(title='Aegis reference gateway', version='0.1.0', lifespan=lifespan)

    def identity(request):
        supplied = request.headers.get('authorization', '')
        for key, tenant in tenants.items():
            if hmac.compare_digest(supplied, 'Bearer ' + key):
                return tenant
        raise HTTPException(401, 'Invalid credentials', headers={'WWW-Authenticate': 'Bearer'})

    def audit(request_id, tenant, provider, outcome, started):
        log.info(json.dumps({'request_id': request_id, 'tenant': tenant.name, 'provider': provider, 'outcome': outcome, 'elapsed_ms': round((time.monotonic()-started)*1000, 2)}))

    @app.get('/healthz')
    async def health():
        return {'status': 'alive'}

    @app.post('/v1/chat/completions')
    async def chat(body: Completion, request: Request):
        tenant = identity(request)
        allowed = [p for p in providers if p.private or (not tenant.private_only and body.classification == 'public')]
        if not allowed:
            raise HTTPException(503, 'No eligible provider')
        request_id = str(uuid.uuid4())
        started = time.monotonic()
        deadline = asyncio.get_running_loop().time() + request_timeout
        release = admission.acquire(tenant.name)
        if release is None:
            raise HTTPException(429, 'Concurrency limit reached', headers={'Retry-After':'1'})
        handed_off = False
        try:
            async with asyncio.timeout_at(deadline):
                for p in allowed:
                    payload = body.model_dump(exclude={'classification'})
                    payload['model'] = p.model
                    headers = {'Authorization': 'Bearer ' + p.key} if p.key else {}
                    upstream = None
                    try:
                        # Stream both response types so a large JSON body is never
                        # eagerly buffered by the HTTP client.
                        upstream = await app.state.client.send(
                            app.state.client.build_request('POST', p.url.rstrip('/') + '/chat/completions',
                                                           json=payload, headers=headers), stream=True)
                        if upstream.status_code in (429, 500, 502, 503, 504):
                            audit(request_id, tenant, p.name, 'retryable_status', started)
                            continue
                        if upstream.status_code != 200:
                            audit(request_id, tenant, p.name, 'rejected', started)
                            raise HTTPException(502, 'Provider rejected request')
                        if body.stream:
                            if 'text/event-stream' not in upstream.headers.get('content-type','').lower():
                                raise HTTPException(502, 'Invalid stream content type')
                            response = BoundedStream(
                                upstream, deadline=deadline, limit=stream_limit, release=release,
                                audit=lambda outcome, provider=p: audit(request_id, tenant, provider.name, outcome, started),
                                media_type='text/event-stream',
                                headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
                            upstream = None
                            handed_off = True
                            return response
                        raw = bytearray()
                        async for chunk in bounded_bytes(upstream, response_limit):
                            raw.extend(chunk)
                        try:
                            data = json.loads(raw)
                            if not isinstance(data, dict) or not isinstance(data.get('choices'), list):
                                raise ValueError('Unexpected completion format')
                        except ValueError:
                            raise HTTPException(502, 'Invalid provider response')
                        data['model'] = body.model
                        audit(request_id, tenant, p.name, 'completed', started)
                        return JSONResponse(data, headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
                    except ResponseTooLarge:
                        audit(request_id, tenant, p.name, 'response_limit', started)
                        raise HTTPException(502, 'Provider response exceeded limit')
                    except httpx.RequestError:
                        audit(request_id, tenant, p.name, 'transport_error', started)
                        continue
                    finally:
                        if upstream is not None:
                            await close_response(upstream)
                raise HTTPException(503, 'Eligible providers unavailable', headers={'X-Request-ID':request_id})
        except TimeoutError:
            audit(request_id, tenant, None, 'request_deadline', started)
            raise HTTPException(504, 'Gateway request deadline exceeded', headers={'X-Request-ID':request_id})
        finally:
            if not handed_off:
                release()
    return app

app = create_app()
