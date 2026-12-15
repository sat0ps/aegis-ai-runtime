"""Independent adapter and public error contract regression tests."""
import asyncio
import json
import uuid

import httpx
import pytest

from aegis.app import Provider, Tenant, create_app
from aegis.mock import synthetic_completion
from aegis.providers import Message, OpenAIAdapter, ProviderRequest


BODY = {"model":"engineering-assistant", "messages":[{"role":"user","content":"synthetic"}]}


def build(handler, **kwargs):
    return create_app(providers=kwargs.pop("providers", [Provider("local","http://local/v1","local-model",True)]),
                      tenants={"key":Tenant("tenant",False)}, transport=httpx.MockTransport(handler), **kwargs)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def check_error(response, status, code):
    assert response.status_code == status
    detail = response.json()["error"]
    assert set(detail) == {"code","message","request_id"}
    assert detail["code"] == code
    assert str(uuid.UUID(detail["request_id"])) == response.headers["x-request-id"]
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("url", ["file:///tmp/model","http://user:secret@host/v1",
                                "http://host/v1?key=secret","http://host/v1#fragment",
                                "http://host:99999/v1","http://bad host/v1"])
def test_rejects_invalid_configured_urls(url):
    with pytest.raises(ValueError, match="Invalid provider configuration"):
        Provider("bad",url,"model",True)


@pytest.mark.asyncio
async def test_adapter_maps_model_and_auth_without_leaking_policy():
    seen = []
    def handler(req):
        seen.append(req)
        return httpx.Response(200, json=synthetic_completion())
    p = Provider("local","http://local/v1/","real-model",True,"upstream-secret")
    assert "upstream-secret" not in repr(p)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        response = await OpenAIAdapter(p).open(c,ProviderRequest(
            model="alias", messages=[Message(role="user",content="test")]))
        await response.aclose()
    req = seen[0]
    assert str(req.url) == "http://local/v1/chat/completions"
    assert req.headers["authorization"] == "Bearer upstream-secret"
    assert req.headers["accept"] == "application/json"
    assert json.loads(req.content) == {"model":"real-model","messages":[{"role":"user","content":"test"}],
                                       "stream":False,"max_tokens":128}


@pytest.mark.asyncio
async def test_private_first_even_if_cloud_configured_first():
    seen=[]
    def handler(req):
        seen.append(req)
        return httpx.Response(200,json=synthetic_completion())
    app=build(handler,providers=[Provider("cloud","http://cloud/v1","c",False),
                                 Provider("local","http://local/v1","p",True)])
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json={**BODY,"classification":"public"},
                       headers={"Authorization":"Bearer key","X-Request-ID":"forged","X-Secret":"caller"})
        assert r.status_code==200 and r.headers["x-request-id"]!="forged"
    assert len(seen)==1 and seen[0].url.host=="local"
    assert "authorization" not in seen[0].headers and "x-secret" not in seen[0].headers
    assert "classification" not in json.loads(seen[0].content)


@pytest.mark.asyncio
async def test_adapter_never_follows_redirect():
    seen=[]
    def handler(req):
        seen.append(req.url.host)
        return httpx.Response(307,headers={"location":"http://other/v1/chat/completions"})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler),follow_redirects=True) as c:
        r=await OpenAIAdapter(Provider("local","http://local/v1","m",True)).open(
            c,ProviderRequest(model="alias",messages=[Message(role="user",content="test")]))
        assert r.status_code==307
        await r.aclose()
    assert seen==["local"]


@pytest.mark.asyncio
async def test_expected_errors_are_redacted_and_correlated():
    def handler(req):
        raise AssertionError("Invalid request must not reach upstream")
    app=build(handler)
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json=BODY)
        check_error(r,401,"invalid_credentials")
        assert r.headers["www-authenticate"]=="Bearer"
        bad={**BODY,"messages":[{"role":"user","content":{"secret":"private-data"}}]}
        r2=await c.post("/v1/chat/completions",json=bad,headers={"Authorization":"Bearer key"})
        check_error(r2,422,"invalid_request")
        assert "private-data" not in r2.text
        assert r2.headers["x-request-id"]!=r.headers["x-request-id"]
        r3=await c.get("/missing")
        check_error(r3,404,"not_found")
        r4=await c.get("/v1/chat/completions")
        check_error(r4,405,"method_not_allowed")
        assert "POST" in r4.headers["allow"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status,code", [(400,"provider_rejected"),(503,"providers_unavailable")])
async def test_upstream_errors_use_generic_envelope(status,code):
    app=build(lambda req:httpx.Response(status,text="provider-secret"))
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json=BODY,headers={"Authorization":"Bearer key"})
        check_error(r,502 if status==400 else 503,code)
        assert "provider-secret" not in r.text


@pytest.mark.asyncio
async def test_injected_adapter_interface_receives_only_typed_payload():
    seen=[]
    class Adapter:
        def __init__(self, provider):
            self.provider=provider
        async def open(self, client, request):
            assert isinstance(request,ProviderRequest)
            seen.append((self.provider.name,request.model_dump()))
            r=httpx.Response(200,json=synthetic_completion())
            r.request=httpx.Request("POST","http://synthetic")
            return r
    app=build(lambda req: (_ for _ in ()).throw(AssertionError("Transport should not be called")),
              adapter_factory=Adapter)
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json=BODY,headers={"Authorization":"Bearer key"})
        assert r.status_code==200 and r.json()["model"]=="engineering-assistant"
    assert seen[0][0]=="local" and "classification" not in seen[0][1]


@pytest.mark.asyncio
async def test_openapi_documents_error_schema():
    app=build(lambda req:httpx.Response(200))
    async with app.router.lifespan_context(app),client(app) as c:
        schema=(await c.get("/openapi.json")).json()
        response=schema["paths"]["/v1/chat/completions"]["post"]["responses"]["502"]
        assert response["content"]["application/json"]["schema"]["$ref"].endswith("/ErrorEnvelope")


@pytest.mark.asyncio
async def test_non_ascii_bearer_header_fails_with_controlled_401():
    app=build(lambda req: (_ for _ in ()).throw(AssertionError("No upstream allowed")))
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json=BODY,
                       headers=[(b"authorization", b"Bearer \xff")])
        check_error(r,401,"invalid_credentials")


@pytest.mark.asyncio
async def test_deadline_error_contract():
    async def handler(req):
        await asyncio.sleep(1)
        return httpx.Response(200,json=synthetic_completion())
    app=build(handler,request_timeout=0.05)
    async with app.router.lifespan_context(app),client(app) as c:
        r=await c.post("/v1/chat/completions",json=BODY,headers={"Authorization":"Bearer key"})
        check_error(r,504,"deadline_exceeded")


@pytest.mark.asyncio
async def test_capacity_error_contract_preserves_retry_after():
    entered,release=asyncio.Event(),asyncio.Event()
    async def handler(req):
        entered.set()
        await release.wait()
        return httpx.Response(200,json=synthetic_completion())
    app=build(handler,global_limit=1)
    async with app.router.lifespan_context(app),client(app) as c:
        first=asyncio.create_task(c.post("/v1/chat/completions",json=BODY,
                                        headers={"Authorization":"Bearer key"}))
        await asyncio.wait_for(entered.wait(),1)
        try:
            r=await c.post("/v1/chat/completions",json=BODY,headers={"Authorization":"Bearer key"})
            check_error(r,429,"capacity_exhausted")
            assert r.headers["retry-after"]=="1"
        finally:
            release.set()
        assert (await first).status_code==200
