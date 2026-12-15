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
from fastapi.responses import JSONResponse, StreamingResponse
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


def create_app(*, providers=None, tenants=None, transport=None):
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
    limits = {t.name: asyncio.Semaphore(t.concurrency) for t in tenants.values()}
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
        gate = limits[tenant.name]
        try:
            await asyncio.wait_for(gate.acquire(), timeout=0.1)
        except TimeoutError:
            raise HTTPException(429, 'Concurrency limit reached', headers={'Retry-After':'1'})
        handed_off = False
        try:
            for p in allowed:
                payload = body.model_dump(exclude={'classification'})
                payload['model'] = p.model
                headers = {'Authorization': 'Bearer ' + p.key} if p.key else {}
                try:
                    upstream = await app.state.client.send(app.state.client.build_request('POST', p.url.rstrip('/') + '/chat/completions', json=payload, headers=headers), stream=body.stream)
                except httpx.RequestError:
                    audit(request_id, tenant, p.name, 'transport_error', started)
                    continue
                if upstream.status_code in (429, 500, 502, 503, 504):
                    await upstream.aclose()
                    audit(request_id, tenant, p.name, 'retryable_status', started)
                    continue
                if upstream.status_code != 200:
                    await upstream.aclose()
                    audit(request_id, tenant, p.name, 'rejected', started)
                    raise HTTPException(502, 'Provider rejected request')
                if body.stream:
                    if 'text/event-stream' not in upstream.headers.get('content-type','').lower():
                        await upstream.aclose()
                        raise HTTPException(502, 'Invalid stream content type')
                    async def relay(response=upstream, provider=p):
                        outcome = 'stream_interrupted'
                        try:
                            async for chunk in response.aiter_bytes():
                                yield chunk
                            outcome = 'stream_closed'
                        finally:
                            await response.aclose()
                            gate.release()
                            audit(request_id, tenant, provider.name, outcome, started)
                    handed_off = True
                    return StreamingResponse(relay(), media_type='text/event-stream', headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
                try:
                    data = upstream.json()
                    if not isinstance(data, dict) or not isinstance(data.get('choices'), list):
                        raise ValueError('Unexpected completion format')
                except ValueError:
                    raise HTTPException(502, 'Invalid provider response')
                finally:
                    await upstream.aclose()
                data['model'] = body.model
                audit(request_id, tenant, p.name, 'completed', started)
                return JSONResponse(data, headers={'X-Request-ID':request_id, 'Cache-Control':'no-store'})
            raise HTTPException(503, 'Eligible providers unavailable', headers={'X-Request-ID':request_id})
        finally:
            if not handed_off:
                gate.release()
    return app

app = create_app()
