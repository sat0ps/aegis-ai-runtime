"""Actual Redis integration tests; CI starts a disposable service container."""
import asyncio
import os
import uuid

import httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from aegis.app import Provider, Tenant, create_app
from aegis.distributed import RedisAdmission, RedisSettings
from aegis.errors import GatewayError
from aegis.mock import synthetic_completion


@pytest_asyncio.fixture
async def redis_config():
    url = os.getenv("AEGIS_TEST_REDIS_URL")
    if not url:
        if os.getenv("CI") == "true":
            pytest.fail("CI requires a real Redis service")
        pytest.skip("Set AEGIS_TEST_REDIS_URL to run real Redis integration tests")
    settings = RedisSettings(url, "test-" + uuid.uuid4().hex)
    async with settings.connect() as client:
        assert await client.ping()
        yield settings
        # Delete only the isolated test namespace, never flush a database.
        async for key in client.scan_iter(match="aegis:{"+settings.namespace+"}:*"):
            await client.delete(key)


BODY={"model":"engineering-assistant","messages":[{"role":"user","content":"synthetic"}]}
TENANTS={"a-key":Tenant("a",True,1),"b-key":Tenant("b",True,1)}


def app_for(settings, handler):
    return create_app(providers=[Provider("private","http://private/v1","model",True)],
                      tenants=TENANTS,transport=httpx.MockTransport(handler),
                      admission_mode="redis",redis_settings=settings,global_limit=2)


def http_client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test")


async def request(client, key):
    return await client.post("/v1/chat/completions",json=BODY,
                             headers={"Authorization":"Bearer "+key})


@pytest.mark.asyncio
async def test_atomic_shared_limits_two_clients(redis_config):
    async with redis_config.connect() as one, redis_config.connect() as two:
        a=RedisAdmission(one,redis_config,{"a":2,"b":2},3,5000)
        b=RedisAdmission(two,redis_config,{"a":2,"b":2},3,5000)
        await asyncio.gather(a.initialize(),b.initialize())
        results=await asyncio.gather(*(backend.acquire("a") for backend in [a,b]*10))
        leases=[x for x in results if x is not None]
        assert len(leases)==2
        other=await b.acquire("b")
        assert other is not None and await a.acquire("b") is None
        await asyncio.gather(*(lease() for lease in [*leases,other]))
        next_lease=await a.acquire("a")
        assert next_lease is not None
        await next_lease()


@pytest.mark.asyncio
async def test_gateway_replicas_share_tenant_and_global_capacity(redis_config):
    entered_a,entered_b,finish=asyncio.Event(),asyncio.Event(),asyncio.Event()
    async def first_handler(req):
        entered_a.set()
        await finish.wait()
        return httpx.Response(200,json=synthetic_completion())
    async def second_handler(req):
        entered_b.set()
        await finish.wait()
        return httpx.Response(200,json=synthetic_completion())
    a=app_for(redis_config,first_handler)
    b=app_for(redis_config,second_handler)
    async with a.router.lifespan_context(a),b.router.lifespan_context(b),http_client(a) as one,http_client(b) as two:
        first=asyncio.create_task(request(one,"a-key"))
        await asyncio.wait_for(entered_a.wait(),2)
        try:
            denied=await request(two,"a-key")
            assert denied.status_code==429
            second=asyncio.create_task(request(two,"b-key"))
            await asyncio.wait_for(entered_b.wait(),2)
            assert (await request(one,"b-key")).status_code==429
        finally:
            finish.set()
        assert (await first).status_code==200
        assert (await second).status_code==200
        assert (await request(two,"a-key")).status_code==200


@pytest.mark.asyncio
async def test_crashed_lease_expires_without_releasing_new_owner(redis_config):
    async with redis_config.connect() as one,redis_config.connect() as two:
        a=RedisAdmission(one,redis_config,{"a":1},1,120)
        b=RedisAdmission(two,redis_config,{"a":1},1,120)
        await a.initialize()
        await b.initialize()
        old=await a.acquire("a")
        assert old is not None and await b.acquire("a") is None
        await asyncio.sleep(0.20)
        new=await b.acquire("a")
        assert new is not None
        await old()
        assert await a.acquire("a") is None
        await new()
        third=await a.acquire("a")
        assert third is not None
        await third()


@pytest.mark.asyncio
async def test_conflicting_replica_config_and_missing_policy_fail_closed(redis_config):
    async with redis_config.connect() as one,redis_config.connect() as two:
        a=RedisAdmission(one,redis_config,{"a":1},1,5000)
        b=RedisAdmission(two,redis_config,{"a":2},2,5000)
        await a.initialize()
        with pytest.raises(GatewayError) as err:
            await b.initialize()
        assert err.value.status_code==503
        assert not await b.ready()
        await one.delete(a.config_key)
        assert not await a.ready()
        with pytest.raises(GatewayError):
            await a.acquire("a")


@pytest.mark.asyncio
async def test_gateway_redis_connection_failure_never_falls_back_local(redis_config):
    def forbidden(req):
        raise AssertionError("Unavailable admission must not dispatch inference")
    app=app_for(redis_config,forbidden)
    async with app.router.lifespan_context(app),http_client(app) as c:
        assert (await c.get("/readyz")).status_code==200
        # A second independent connection is deliberately unreachable; the
        # actual Redis service is not stopped or shared data modified.
        async with Redis(host="127.0.0.1",port=1,socket_connect_timeout=0.1,
                         socket_timeout=0.1) as broken:
            app.state.distributed_admission.client=broken
            assert (await c.get("/readyz")).status_code==503
            result=await request(c,"a-key")
            assert result.status_code==503
            assert result.json()["error"]["code"]=="admission_unavailable"


@pytest.mark.asyncio
async def test_gateway_cancellation_releases_shared_capacity(redis_config):
    entered=asyncio.Event()
    async def blocked(req):
        entered.set()
        await asyncio.sleep(10)
    a=app_for(redis_config,blocked)
    b=app_for(redis_config,lambda req:httpx.Response(200,json=synthetic_completion()))
    async with a.router.lifespan_context(a),b.router.lifespan_context(b),http_client(a) as one,http_client(b) as two:
        pending=asyncio.create_task(request(one,"a-key"))
        await asyncio.wait_for(entered.wait(),2)
        assert (await request(two,"a-key")).status_code==429
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert (await request(two,"a-key")).status_code==200


@pytest.mark.parametrize("url",["redis://remote.example.test:6379/0","http://127.0.0.1:6379",
                               "rediss://remote.example.test/0?ssl_check_hostname=false"])
def test_redis_config_requires_tls_for_remote_and_disallows_overrides(url):
    with pytest.raises(ValueError):
        RedisSettings(url)
