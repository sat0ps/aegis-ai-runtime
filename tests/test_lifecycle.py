"""Regression tests for deadline, admission and response lifecycle."""
import asyncio

import httpx
import pytest

from aegis.app import Provider, Tenant, create_app
from aegis.lifecycle import Admission, BoundedStream, ResponseTooLarge
from aegis.mock import synthetic_completion

PROVIDERS = [
    Provider("local", "http://local/v1", "local", True),
    Provider("cloud", "http://cloud/v1", "cloud", False),
]
TENANTS = {"a": Tenant("a", False, 2), "b": Tenant("b", True, 2)}
BODY = {"model": "engineering-assistant", "messages": [{"role": "user", "content": "synthetic"}]}


def make(handler, **kwargs):
    return create_app(providers=PROVIDERS, tenants=TENANTS,
                      transport=httpx.MockTransport(handler), **kwargs)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def post(c, key="a", **body):
    return await c.post("/v1/chat/completions", json={**BODY, **body},
                        headers={"Authorization": "Bearer " + key})


def good():
    return httpx.Response(200, json=synthetic_completion(content="ok"))


def test_admission_global_tenant_and_idempotent_release():
    gate = Admission({"a": 1, "b": 2}, 2)
    a = gate.acquire("a")
    assert a and gate.acquire("a") is None
    b = gate.acquire("b")
    assert b and gate.acquire("b") is None
    a()
    a()
    next_a = gate.acquire("a")
    assert next_a and gate.active == 2
    next_a()
    b()
    assert gate.active == 0


@pytest.mark.asyncio
async def test_deadline_does_not_reset_on_fallback():
    seen = []
    async def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            await asyncio.sleep(0.12)
            return httpx.Response(503)
        # Each attempt fits in a fresh 0.2 s budget, but their sum does not.
        await asyncio.sleep(0.14)
        return good()
    app = make(handler, request_timeout=0.2, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        r = await post(c, classification="public")
        assert r.status_code == 504
        assert seen == ["local", "cloud"]


@pytest.mark.asyncio
async def test_timeout_releases_admission_and_preserves_private_policy():
    seen = []
    async def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            await asyncio.sleep(1)
        return good()
    app = make(handler, request_timeout=0.05, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c, "b", classification="public")).status_code == 504
        assert (await post(c, "b")).status_code == 200
    assert seen == ["local", "local"]


@pytest.mark.asyncio
async def test_global_backpressure_across_tenants():
    entered, proceed = asyncio.Event(), asyncio.Event()
    async def handler(req):
        entered.set()
        await proceed.wait()
        return good()
    app = make(handler, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        first = asyncio.create_task(post(c))
        await entered.wait()
        try:
            assert (await post(c, "b")).status_code == 429
        finally:
            proceed.set()
        assert (await first).status_code == 200
        assert (await post(c, "b")).status_code == 200


@pytest.mark.asyncio
async def test_cancelled_request_releases_slot():
    entered = asyncio.Event()
    calls = 0
    async def handler(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await asyncio.sleep(10)
        return good()
    app = make(handler, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        task = asyncio.create_task(post(c))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (await post(c, "b")).status_code == 200


class Chunks(httpx.AsyncByteStream):
    def __init__(self, parts, delay=0):
        self.parts, self.delay = parts, delay
        self.closed = False

    async def __aiter__(self):
        for part in self.parts:
            if self.delay:
                await asyncio.sleep(self.delay)
            yield part

    async def aclose(self):
        self.closed = True


@pytest.mark.asyncio
async def test_nonstream_body_limit_closes_response():
    upstream = Chunks([b"x" * 300, b"x" * 300])
    calls = 0
    def handler(req):
        nonlocal calls
        calls += 1
        return httpx.Response(200, stream=upstream) if calls == 1 else good()
    app = make(handler, response_limit=512, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c)).status_code == 502
        assert upstream.closed
        assert (await post(c)).status_code == 200


@pytest.mark.asyncio
async def test_trickling_stream_has_absolute_deadline():
    upstream = Chunks([b": heartbeat\n\n"] * 30, delay=0.02)
    seen = []
    def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=upstream)
        return good()
    app = make(handler, request_timeout=0.12, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        with pytest.raises(TimeoutError):
            await post(c, stream=True, classification="public")
        assert upstream.closed
        assert seen == ["local"]
        assert (await post(c)).status_code == 200


@pytest.mark.asyncio
async def test_stream_byte_limit_releases_slot_without_fallback():
    upstream = Chunks([b": " + b"x"*40 + b"\n\n"] * 3)
    seen = []
    def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=upstream)
        return good()
    app = make(handler, stream_limit=64, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        with pytest.raises(ResponseTooLarge):
            await post(c, stream=True, classification="public")
        assert upstream.closed and seen == ["local"]
        assert (await post(c)).status_code == 200


@pytest.mark.asyncio
async def test_asgi_send_stall_is_bounded():
    upstream = Chunks([b"data: x\n\n"])
    response = httpx.Response(200, stream=upstream)
    response.request = httpx.Request("POST", "http://local")
    released, events = [], []
    stream = BoundedStream(response, deadline=asyncio.get_running_loop().time()+0.05,
                           limit=100, release=lambda: released.append(True), audit=events.append)
    async def send(message):
        await asyncio.sleep(1)
    async def receive():
        await asyncio.sleep(1)
    with pytest.raises(TimeoutError):
        await stream({"type":"http","asgi":{"spec_version":"2.4"}}, receive, send)
    assert upstream.closed and released == [True] and events == ["stream_deadline"]


@pytest.mark.asyncio
async def test_nonstream_trickle_is_bounded_and_closed():
    upstream = Chunks([b" "] * 50, delay=0.02)
    seen = []
    def handler(req):
        seen.append(req.url.host)
        if len(seen) == 1:
            return httpx.Response(200, stream=upstream)
        return good()
    app = make(handler, request_timeout=0.12, global_limit=1)
    async with app.router.lifespan_context(app), client(app) as c:
        assert (await post(c, classification="public")).status_code == 504
        assert upstream.closed
        assert seen == ["local"]
        assert (await post(c)).status_code == 200


@pytest.mark.asyncio
async def test_asgi_disconnect_releases_upstream_and_admission():
    upstream = Chunks([b"data: x\n\n"])
    response = httpx.Response(200, stream=upstream)
    response.request = httpx.Request("POST", "http://local")
    released, events = [], []
    stream = BoundedStream(response, deadline=asyncio.get_running_loop().time()+1,
                           limit=100, release=lambda: released.append(True), audit=events.append)
    async def send(message):
        raise OSError("client disconnected")
    async def receive():
        await asyncio.sleep(1)
    from starlette.requests import ClientDisconnect
    with pytest.raises(ClientDisconnect):
        await stream({"type":"http","asgi":{"spec_version":"2.4"}}, receive, send)
    assert upstream.closed and released == [True] and events == ["stream_interrupted"]
