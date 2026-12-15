import asyncio
import httpx
import pytest
from aegis.app import create_app, Provider, Tenant
from aegis.mock import synthetic_completion, synthetic_chunk, sse

P = [Provider('local','http://local/v1','local-model',True), Provider('cloud','http://cloud/v1','cloud-model',False)]
T = {'private-key':Tenant('private',True,1),'public-key':Tenant('public',False,1)}
BODY = {'model':'engineering-assistant','messages':[{'role':'user','content':'synthetic question'}]}

def auth(key='public-key'): return {'Authorization':'Bearer '+key}

def setup(handler): return create_app(providers=P, tenants=T, transport=httpx.MockTransport(handler))

def ok(req): return httpx.Response(200,json=synthetic_completion('provider-model','ok'))

@pytest.mark.asyncio
@pytest.mark.parametrize('key,classification,expected,calls', [('private-key','public',503,['local']),('public-key','internal',503,['local']),('public-key','public',200,['local','cloud'])])
async def test_policy_fallback(key,classification,expected,calls):
    seen=[]
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(503) if req.url.host=='local' else ok(req)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        r=await c.post('/v1/chat/completions',json={**BODY,'classification':classification},headers=auth(key))
        assert r.status_code==expected
        assert seen==calls

@pytest.mark.asyncio
async def test_auth_and_validation():
    def handler(req): raise AssertionError('No upstream call expected')
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        assert (await c.post('/v1/chat/completions',json=BODY)).status_code==401
        assert (await c.post('/v1/chat/completions',json={**BODY,'max_tokens':513},headers=auth())).status_code==422

@pytest.mark.asyncio
async def test_local_preference_and_alias():
    seen=[]
    def handler(req): seen.append(req.url.host); return ok(req)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        r=await c.post('/v1/chat/completions',json={**BODY,'classification':'public'},headers=auth())
        assert r.status_code==200 and r.json()['model']=='engineering-assistant'
        assert seen==['local'] and r.headers['x-request-id']

@pytest.mark.asyncio
async def test_concurrency_and_recovery():
    started=asyncio.Event(); release=asyncio.Event()
    async def handler(req): started.set(); await release.wait(); return ok(req)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        first=asyncio.create_task(c.post('/v1/chat/completions',json=BODY,headers=auth()))
        await started.wait()
        try: assert (await c.post('/v1/chat/completions',json=BODY,headers=auth())).status_code==429
        finally: release.set()
        assert (await first).status_code==200
        assert (await c.post('/v1/chat/completions',json=BODY,headers=auth())).status_code==200

@pytest.mark.asyncio
async def test_stream_passthrough():
    app=setup(lambda r:httpx.Response(200,headers={'Content-Type':'text/event-stream'},content=sse(synthetic_chunk())+sse(synthetic_chunk(content='',finish_reason='stop'))+b'data: [DONE]\n\n'))
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        for _ in range(2):
            r=await c.post('/v1/chat/completions',json={**BODY,'stream':True},headers=auth())
            assert r.status_code==200 and 'data: [DONE]' in r.text

@pytest.mark.asyncio
async def test_nonretryable_rejection_does_not_fallback():
    seen=[]
    def handler(req): seen.append(req.url.host); return httpx.Response(400)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        r=await c.post('/v1/chat/completions',json={**BODY,'classification':'public'},headers=auth())
        assert r.status_code==502 and seen==['local']

@pytest.mark.asyncio
async def test_transport_failure_and_privacy():
    seen=[]
    def handler(req): seen.append(req.url.host); raise httpx.ConnectError('test',request=req)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        r=await c.post('/v1/chat/completions',json=BODY,headers=auth())
        assert r.status_code==503 and seen==['local']

@pytest.mark.asyncio
async def test_invalid_stream_is_rejected_and_slot_released():
    app=setup(lambda r:httpx.Response(200,json={'choices':[]}))
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        for _ in range(2):
            r=await c.post('/v1/chat/completions',json={**BODY,'stream':True},headers=auth())
            assert r.status_code==502

@pytest.mark.asyncio
async def test_stream_failure_never_switches_provider():
    seen=[]
    class BrokenStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield sse(synthetic_chunk(content='partial'))
            raise httpx.ReadError('broken stream')
    def handler(req):
        seen.append(req.url.host)
        if len(seen)==1:
            return httpx.Response(200,headers={'Content-Type':'text/event-stream'},stream=BrokenStream())
        return ok(req)
    app=setup(handler)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as c:
        with pytest.raises(httpx.ReadError):
            await c.post('/v1/chat/completions',json={**BODY,'classification':'public','stream':True},headers=auth())
        assert seen==['local']
        assert (await c.post('/v1/chat/completions',json=BODY,headers=auth())).status_code==200
