"""Drain and optional model-list check integration tests."""
import asyncio

import httpx
import pytest

from aegis.app import Provider, Tenant, create_app
from aegis.mock import synthetic_completion


KEY = "operator-" + "a" * 32
BODY = {"model":"engineering-assistant","messages":[{"role":"user","content":"synthetic"}]}
AUTH = {"Authorization":"Bearer tenant"}
OPS = {"Authorization":"Bearer "+KEY}
PROVIDERS = [Provider("local","http://local/v1","local-model",True,"local-upstream"),
             Provider("cloud","http://cloud/v1","cloud-model",False,"cloud-upstream")]


def make(handler, **kwargs):
    return create_app(providers=PROVIDERS, tenants={"tenant":Tenant("tenant",False,4)},
                      transport=httpx.MockTransport(handler), **kwargs)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test")


async def post(c, **body):
    return await c.post("/v1/chat/completions",json={**BODY,**body},headers=AUTH)


@pytest.mark.asyncio
async def test_operator_route_disabled_by_default():
    app=make(lambda req:httpx.Response(200,json=synthetic_completion()))
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await c.post("/-/drain",headers=OPS)).status_code==404


@pytest.mark.asyncio
async def test_drain_withdraws_readiness_and_allows_inflight_to_finish():
    entered, release=asyncio.Event(),asyncio.Event()
    async def handler(req):
        entered.set()
        await release.wait()
        return httpx.Response(200,json=synthetic_completion())
    app=make(handler,drain_key=KEY,drain_timeout=1)
    async with app.router.lifespan_context(app),client(app) as c:
        first=asyncio.create_task(post(c))
        await asyncio.wait_for(entered.wait(),1)
        assert (await c.post("/-/drain",headers=AUTH)).status_code==401
        assert (await c.get("/readyz")).status_code==200
        stop=asyncio.create_task(c.post("/-/drain",headers=OPS))
        for _ in range(100):
            if not app.state.drain.accepting:
                break
            await asyncio.sleep(0.001)
        try:
            assert (await c.get("/readyz")).status_code==503
            assert (await c.get("/healthz")).status_code==200
            rejected=await post(c)
            assert rejected.status_code==503
            assert rejected.json()["error"]["code"]=="gateway_draining"
            assert rejected.headers["x-request-id"]==rejected.json()["error"]["request_id"]
        finally:
            release.set()
        assert (await first).status_code==200
        assert (await stop).json()=={"status":"drained","remaining":0}
        assert not app.state.drain.tasks


@pytest.mark.asyncio
async def test_drain_cancels_stalled_request_after_budget():
    entered, cleaned=asyncio.Event(),asyncio.Event()
    async def handler(req):
        entered.set()
        try:
            await asyncio.sleep(10)
        finally:
            cleaned.set()
    app=make(handler,drain_key=KEY,drain_timeout=0.02,cancel_grace=1)
    async with app.router.lifespan_context(app),client(app) as c:
        first=asyncio.create_task(post(c))
        await asyncio.wait_for(entered.wait(),1)
        result=await c.post("/-/drain",headers=OPS)
        assert result.status_code==200 and result.json()["remaining"]==0
        with pytest.raises(asyncio.CancelledError):
            await first
        assert cleaned.is_set() and not app.state.drain.tasks


@pytest.mark.asyncio
async def test_drain_cancels_stream_and_closes_upstream():
    entered,closed=asyncio.Event(),asyncio.Event()
    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            entered.set()
            await asyncio.sleep(10)
            yield b""
        async def aclose(self):
            closed.set()
    app=make(lambda req:httpx.Response(200,headers={"content-type":"text/event-stream"},stream=Stream()),
             drain_key=KEY,drain_timeout=0.02,cancel_grace=1)
    async with app.router.lifespan_context(app),client(app) as c:
        task=asyncio.create_task(post(c,stream=True))
        await asyncio.wait_for(entered.wait(),1)
        assert (await c.post("/-/drain",headers=OPS)).status_code==200
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set() and not app.state.drain.tasks


class Clock:
    now=0.0
    def __call__(self):
        return self.now


@pytest.mark.asyncio
async def test_active_health_filters_model_availability_without_leaking_policy():
    seen=[]
    local_ok=False
    def handler(req):
        seen.append((req.method,req.url.host,req.headers.get("authorization")))
        if req.method=="GET":
            model="local-model" if req.url.host=="local" and local_ok else (
                "cloud-model" if req.url.host=="cloud" else "wrong-model")
            return httpx.Response(200,json={"data":[{"id":model}]})
        return httpx.Response(200,json=synthetic_completion())
    app=make(handler,active_health=True,probe_interval=100,probe_max_age=200)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await c.get("/readyz")).status_code==503
        assert (await post(c)).status_code==503
        assert (await post(c,classification="public")).status_code==200
        result=(await c.get("/v1/provider-health",headers=AUTH)).json()
        assert len(result["providers"])==1
        assert result["providers"][0]["model_list_status"]=="unavailable"
        assert ("GET","local","Bearer local-upstream") in seen
        assert ("GET","cloud","Bearer cloud-upstream") in seen
        assert [host for method,host,_ in seen if method=="POST"]==["cloud"]
        local_ok=True
        await app.state.model_health.probe_once(app.state.client)
        assert (await c.get("/readyz")).status_code==200
        assert (await post(c)).status_code==200


@pytest.mark.asyncio
async def test_model_observation_expires_and_does_not_certify_inference():
    clock=Clock()
    def handler(req):
        if req.method=="GET":
            return httpx.Response(200,json={"data":[{"id":req.url.host+"-model"}]})
        return httpx.Response(503)
    app=make(handler,active_health=True,probe_interval=10,probe_max_age=20,
             probe_clock=clock,breaker_threshold=1)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await c.get("/readyz")).status_code==200
        assert (await post(c)).status_code==503
        await app.state.model_health.probe_once(app.state.client)
        assert (await c.get("/readyz")).status_code==503
        clock.now=21
        result=(await c.get("/v1/provider-health",headers=AUTH)).json()
        assert result["providers"][0]["model_list_status"]=="stale"


@pytest.mark.asyncio
async def test_probe_timeout_fails_closed():
    async def handler(req):
        if req.url.host=="local":
            await asyncio.sleep(1)
        return httpx.Response(200,json={"data":[{"id":"cloud-model"}]})
    app=make(handler,active_health=True,probe_timeout=0.02,probe_interval=100,probe_max_age=200)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await c.get("/readyz")).status_code==503
        assert (await post(c)).status_code==503


@pytest.mark.asyncio
async def test_probe_redirect_and_oversized_response_rejected():
    seen=[]
    def handler(req):
        seen.append(req.url.host)
        if req.url.host=="local":
            return httpx.Response(307,headers={"location":"http://unapproved/models"})
        return httpx.Response(200,content=b"x"*70000)
    app=make(handler,active_health=True,probe_interval=100,probe_max_age=200)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await c.get("/readyz")).status_code==503
        assert (await post(c,classification="public")).status_code==503
        assert sorted(seen)==["cloud","local"]


def test_drain_key_must_be_distinct_and_strong():
    with pytest.raises(ValueError):
        make(lambda req:httpx.Response(200),drain_key="short")
    with pytest.raises(ValueError):
        create_app(providers=PROVIDERS,tenants={KEY:Tenant("tenant",True)},drain_key=KEY)
