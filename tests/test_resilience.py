"""Circuit state-machine and API integration regression tests."""
import asyncio

import httpx
import pytest

from aegis.app import Provider, Tenant, create_app
from aegis.resilience import CircuitBreaker
from aegis.mock import synthetic_completion, synthetic_chunk, sse


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_circuit_recovers_with_one_trial_and_ignores_stale_success():
    clock = Clock()
    b = CircuitBreaker(2, 5, clock)
    stale = b.acquire()
    b.finish(b.acquire(), "failure")
    b.finish(b.acquire(), "failure")
    assert b.state == "open" and b.acquire() is None
    b.finish(stale, "success")
    assert b.state == "open"
    clock.now = 5
    trial = b.acquire()
    assert trial.recovery and b.state == "half_open"
    assert b.acquire() is None
    b.finish(trial, "success")
    assert b.state == "closed" and b.failures == 0


def test_failed_and_neutral_recovery_restart_cooldown():
    clock = Clock()
    b = CircuitBreaker(1, 5, clock)
    b.finish(b.acquire(), "failure")
    clock.now = 5
    b.finish(b.acquire(), "neutral")
    assert b.state == "open" and b.acquire() is None
    clock.now = 10
    b.finish(b.acquire(), "failure")
    assert b.state == "open" and b.retry_at == 15


def test_neutral_closed_outcome_does_not_erase_failures():
    b = CircuitBreaker(2)
    b.finish(b.acquire(), "failure")
    b.finish(b.acquire(), "neutral")
    assert b.failures == 1
    b.finish(b.acquire(), "failure")
    assert b.state == "open"


PROVIDERS = [Provider("local", "http://local/v1", "local", True),
             Provider("cloud", "http://cloud/v1", "cloud", False)]
TENANTS = {"a": Tenant("a", False, 4), "b": Tenant("b", True, 4)}
BODY = {"model":"engineering-assistant", "messages":[{"role":"user","content":"synthetic"}]}


def make(handler, clock, **kwargs):
    return create_app(providers=PROVIDERS, tenants=TENANTS, transport=httpx.MockTransport(handler),
                      breaker_threshold=1, breaker_cooldown=5, breaker_clock=clock, **kwargs)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def post(c, key="a", **body):
    return await c.post("/v1/chat/completions", json={**BODY, **body},
                        headers={"Authorization":"Bearer "+key})


def good():
    return httpx.Response(200, json=synthetic_completion(content="ok"))


@pytest.mark.asyncio
async def test_open_private_circuit_never_routes_private_to_cloud():
    clock = Clock()
    seen = []
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(503) if req.url.host == "local" else good()
    app = make(handler, clock)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await c.get("/readyz")).status_code == 200
        assert (await post(c, "b", classification="public")).status_code == 503
        assert (await c.get("/healthz")).status_code == 200
        assert (await c.get("/readyz")).status_code == 503
        assert (await post(c, "b", classification="public")).status_code == 503
        assert (await post(c, classification="public")).status_code == 200
        assert seen == ["local", "cloud"]
        health = await c.get("/v1/provider-health?classification=public", headers={"Authorization":"Bearer b"})
        assert [x["name"] for x in health.json()["providers"]] == ["local"]
        assert (await c.get("/v1/provider-health")).status_code == 401
        clock.now = 5
        assert (await c.get("/readyz")).status_code == 200


@pytest.mark.asyncio
async def test_only_one_recovery_request_reaches_private_provider():
    clock = Clock()
    entered, release = asyncio.Event(), asyncio.Event()
    seen = []
    async def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            return httpx.Response(503)
        entered.set()
        await release.wait()
        return good()
    app = make(handler, clock)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c)).status_code == 503
        clock.now = 5
        task = asyncio.create_task(post(c))
        await asyncio.wait_for(entered.wait(), 1)
        try:
            assert (await post(c, "b")).status_code == 503
            assert (await c.get("/readyz")).status_code == 503
        finally:
            release.set()
        assert (await task).status_code == 200
        assert (await post(c, "b")).status_code == 200
        assert (await c.get("/readyz")).status_code == 200
        assert seen == ["local", "local", "local"]


@pytest.mark.asyncio
async def test_retry_budget_does_not_try_another_provider():
    seen = []
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(503)
    app = make(handler, Clock(), max_attempts=1)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c, classification="public")).status_code == 503
    assert seen == ["local"]


@pytest.mark.asyncio
async def test_nonretryable_caller_error_does_not_trip_circuit():
    seen = []
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(400)
    app = make(handler, Clock())
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c)).status_code == 502
        assert (await post(c)).status_code == 502
        assert (await c.get("/readyz")).status_code == 200
    assert seen == ["local", "local"]


@pytest.mark.asyncio
async def test_invalid_success_response_trips_circuit():
    app = make(lambda req: httpx.Response(200, json={"wrong":True}), Clock())
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c)).status_code == 502
        assert (await c.get("/readyz")).status_code == 503


@pytest.mark.asyncio
async def test_upstream_stream_error_trips_circuit_without_replay():
    class Broken(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield sse(synthetic_chunk(content="partial"))
            raise httpx.ReadError("synthetic upstream error")
    seen = []
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(200, headers={"content-type":"text/event-stream"}, stream=Broken())
    app = make(handler, Clock())
    async with app.router.lifespan_context(app), client(app) as c:
        with pytest.raises(httpx.ReadError):
            await post(c, classification="public", stream=True)
        assert seen == ["local"]
        assert (await c.get("/readyz")).status_code == 503


@pytest.mark.asyncio
async def test_cancelled_half_open_request_does_not_certify_recovery():
    clock = Clock()
    entered = asyncio.Event()
    calls = 0
    async def handler(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503)
        entered.set()
        await asyncio.sleep(10)
        return good()
    app = make(handler, clock)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c)).status_code == 503
        clock.now = 5
        task = asyncio.create_task(post(c))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (await c.get("/readyz")).status_code == 503
        assert (await post(c)).status_code == 503
        assert calls == 2
