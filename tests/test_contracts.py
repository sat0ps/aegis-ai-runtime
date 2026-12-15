"""Independent contract and incremental framing regression cases."""
import json

import httpx
import pytest

from aegis.app import Provider, Tenant, create_app
from aegis.contracts import ProviderProtocolError, validate_completion, validated_sse


def full():
    return {"id":"case-1","object":"chat.completion","created":1,"model":"upstream",
            "choices":[{"index":0,"message":{"role":"assistant","content":"hello"},
                        "finish_reason":"stop"}],
            "usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}


def chunk(content="", finish=None):
    return {"id":"case-1","object":"chat.completion.chunk","created":1,"model":"upstream",
            "choices":[{"index":0,"delta":{"content":content},"finish_reason":finish}]}


def frame(obj):
    return b"data: "+json.dumps(obj, ensure_ascii=False).encode()+b"\r\n\r\n"


DONE = b"data: [DONE]\r\n\r\n"


async def source(parts):
    for part in parts:
        yield part


async def parse(parts, **kwargs):
    return [event async for event in validated_sse(source(parts), "alias", **kwargs)]


def test_valid_completion_rewrites_alias_and_drops_unknown_fields():
    raw = full()
    raw["private_extension"] = "not part of public contract"
    output = validate_completion(json.dumps(raw).encode(), "alias")
    assert output["model"] == "alias"
    assert output["usage"]["total_tokens"] == 5
    assert "private_extension" not in output


@pytest.mark.parametrize("change", ["empty","role","finish","usage","tool","index","model","type"])
def test_invalid_completion_fields(change):
    raw = full()
    if change == "empty": raw["choices"] = []
    elif change == "role": raw["choices"][0]["message"]["role"] = "user"
    elif change == "finish": raw["choices"][0]["finish_reason"] = "tool_calls"
    elif change == "usage": raw["usage"]["total_tokens"] = 4
    elif change == "tool": raw["choices"][0]["message"]["tool_calls"] = [{}]
    elif change == "index": raw["choices"][0]["index"] = 1
    elif change == "model": raw["model"] = ""
    elif change == "type": raw["usage"]["prompt_tokens"] = "2"
    with pytest.raises(ProviderProtocolError):
        validate_completion(json.dumps(raw).encode(), "alias")


@pytest.mark.asyncio
async def test_fragmented_utf8_crlf_and_usage():
    usage = {**chunk(), "choices":[], "usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}
    wire = b": keepalive\r\n\r\n"+frame(chunk("é"))+frame(chunk(finish="stop"))+frame(usage)+DONE
    events = await parse([wire[i:i+1] for i in range(len(wire))])
    assert len(events) == 4 and events[-1] == b"data: [DONE]\n\n"
    result = json.loads(events[0][6:])
    assert result["model"] == "alias" and result["choices"][0]["delta"]["content"] == "é"
    assert json.loads(events[2][6:])["usage"]["total_tokens"] == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("wire", [
    b"data: broken\n\n",
    frame(chunk("partial")),
    frame(chunk("partial"))+DONE,
    frame(chunk(finish="stop"))+DONE+frame(chunk("extra")),
    frame(chunk(finish="stop"))+frame(chunk("extra"))+DONE,
    frame(chunk("one"))+frame({**chunk(finish="stop"),"id":"changed"})+DONE,
    b"event: unexpected\n\n",
    frame(chunk(finish="stop"))+b"data: [DONE]\n",
])
async def test_invalid_or_truncated_stream_rejected(wire):
    with pytest.raises(ProviderProtocolError):
        await parse([wire])


@pytest.mark.asyncio
async def test_event_size_limit_applies_across_chunks():
    with pytest.raises(ProviderProtocolError):
        await parse([b"data: ", b"x"*40, b"x"*40], event_limit=64)


@pytest.mark.asyncio
async def test_malformed_provider_body_is_generic_and_trips_circuit():
    app = create_app(providers=[Provider("local","http://local/v1","local",True)],
                     tenants={"key":Tenant("tenant",True)}, breaker_threshold=1,
                     transport=httpx.MockTransport(lambda req: httpx.Response(200, json={
                         **full(), "choices":[{"message":{"content":"private malformed payload"}}]})))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),base_url="http://test") as c:
        r = await c.post("/v1/chat/completions",headers={"Authorization":"Bearer key"},
                         json={"model":"engineering-assistant","messages":[{"role":"user","content":"test"}]})
        assert r.status_code == 502 and "private malformed payload" not in r.text
        assert (await c.get("/readyz")).status_code == 503


@pytest.mark.asyncio
async def test_truncated_stream_counts_as_provider_failure_and_never_falls_back():
    seen=[]
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(200,headers={"content-type":"text/event-stream"},
                              content=frame(chunk("incomplete")))
    app = create_app(providers=[Provider("local","http://local/v1","local",True),
                                Provider("cloud","http://cloud/v1","cloud",False)],
                     tenants={"key":Tenant("tenant",False)},breaker_threshold=1,
                     transport=httpx.MockTransport(handler))
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),base_url="http://test") as c:
        with pytest.raises(ProviderProtocolError):
            await c.post("/v1/chat/completions",headers={"Authorization":"Bearer key"},
                         json={"model":"engineering-assistant","messages":[{"role":"user","content":"test"}],
                               "stream":True,"classification":"public"})
        assert seen == ["local"]
        assert (await c.get("/readyz")).status_code == 503
