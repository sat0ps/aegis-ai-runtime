"""Signed synthetic access tokens, key rotation and fail-closed identity tests."""
import asyncio
import json
import time

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from aegis.app import Provider, Tenant, create_app
from aegis.identity import OIDCSettings
from aegis.mock import synthetic_completion


ISSUER="https://identity.example.test"
AUD="aegis-api"
JWKS=ISSUER+"/keys"
BODY={"model":"engineering-assistant","messages":[{"role":"user","content":"synthetic"}]}
SETTINGS=OIDCSettings(ISSUER,AUD,JWKS,cache_ttl=20,min_refresh=2)
POLICIES={"team-a":Tenant("team-a",False,2),"team-b":Tenant("team-b",True,2)}
PROVIDERS=[Provider("local","http://local/v1","local",True),
           Provider("cloud","http://cloud/v1","cloud",False)]


class Clock:
    now=0.0
    def __call__(self):
        return self.now


@pytest.fixture(scope="module")
def keys():
    return [rsa.generate_private_key(public_exponent=65537,key_size=2048) for _ in range(3)]


def jwk(key,kid):
    return {**json.loads(RSAAlgorithm.to_jwk(key.public_key())),"kid":kid,"alg":"RS256","use":"sig"}


def token(key,kid="key-a",changes=None,headers=None,algorithm="RS256"):
    now=int(time.time())
    claims={"iss":ISSUER,"aud":AUD,"sub":"engineer","jti":"synthetic-jti",
            "client_id":"synthetic-client","iat":now,"exp":now+300,
            "tenant_id":"team-a","scope":"aegis:inference aegis:health:read"}
    claims.update(changes or {})
    return jwt.encode(claims,key,algorithm=algorithm,headers={"kid":kid,"typ":"at+jwt",**(headers or {})})


def build(key_handler, provider_handler=None, clock=None, **kwargs):
    if provider_handler is None:
        provider_handler=lambda req:httpx.Response(200,json=synthetic_completion())
    return create_app(providers=PROVIDERS,transport=httpx.MockTransport(provider_handler),
                      auth_mode="oidc",oidc_settings=SETTINGS,tenant_policies=POLICIES,
                      auth_transport=httpx.MockTransport(key_handler),
                      auth_clock=clock or Clock(),**kwargs)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test")


async def post(c,t,**body):
    return await c.post("/v1/chat/completions",json={**BODY,**body},
                        headers={"Authorization":"Bearer "+t,"X-Tenant-ID":"untrusted","X-Scope":"admin"})


@pytest.mark.asyncio
async def test_valid_token_and_policy_mapping(keys):
    key_calls, provider_calls=[],[]
    def key_handler(req):
        key_calls.append(req)
        return httpx.Response(200,json={"keys":[jwk(keys[0],"key-a")]})
    def provider(req):
        provider_calls.append(req)
        return httpx.Response(200,json=synthetic_completion())
    app=build(key_handler,provider)
    async with app.router.lifespan_context(app),client(app) as c:
        t=token(keys[0])
        assert (await post(c,t)).status_code==200
        health=await c.get("/v1/provider-health?classification=public",headers={"Authorization":"Bearer "+t})
        assert health.status_code==200 and [p["name"] for p in health.json()["providers"]]==["local"]
        assert len(key_calls)==1 and str(key_calls[0].url)==JWKS
        assert "authorization" not in key_calls[0].headers
        assert provider_calls[0].url.host=="local" and "authorization" not in provider_calls[0].headers
        assert "x-tenant-id" not in provider_calls[0].headers


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["issuer","audience","expired","future","signature","algorithm",
                                 "id_token","header_key_url","missing_scope","missing_tenant",
                                 "unknown_tenant","lifetime","missing_claim","malformed","demo_key"])
async def test_invalid_or_unauthorised_tokens(keys,case):
    changes,headers={},{}
    key,algorithm=keys[0],"RS256"
    expected=401
    now=int(time.time())
    if case=="issuer": changes["iss"]=ISSUER+"/wrong"
    elif case=="audience": changes["aud"]="different-api"
    elif case=="expired": changes.update(iat=now-600,exp=now-1)
    elif case=="future": changes.update(iat=now+300,exp=now+600)
    elif case=="signature": key=keys[2]
    elif case=="algorithm": key,algorithm="synthetic-secret-that-is-not-an-rsa-key","HS256"
    elif case=="id_token": headers["typ"]="JWT"
    elif case=="header_key_url": headers["jku"]="https://untrusted.example.test/keys"
    elif case=="missing_scope": changes["scope"]="aegis:health:read"; expected=403
    elif case=="missing_tenant": changes["tenant_id"]=None; expected=403
    elif case=="unknown_tenant": changes["tenant_id"]="other-team"; expected=403
    elif case=="lifetime": changes["exp"]=now+7200
    elif case=="missing_claim": changes["jti"]=None
    t=token(key,changes=changes,headers=headers,algorithm=algorithm)
    if case=="malformed": t="not.a.jwt"
    if case=="demo_key": t="demo-static-key"
    def no_inference(req):
        raise AssertionError("Unauthorised request reached provider")
    app=build(lambda req:httpx.Response(200,json={"keys":[jwk(keys[0],"key-a")]}),no_inference)
    async with app.router.lifespan_context(app),client(app) as c:
        r=await post(c,t,classification="public")
        assert r.status_code==expected and t not in r.text
        assert r.json()["error"]["request_id"]==r.headers["x-request-id"]


@pytest.mark.asyncio
async def test_unknown_kid_refresh_is_rate_limited_and_rotation_supported(keys):
    clock=Clock()
    calls=0
    current=0
    def handler(req):
        nonlocal calls
        calls+=1
        return httpx.Response(200,json={"keys":[jwk(keys[current], "key-a" if current==0 else "key-b")]})
    app=build(handler,clock=clock)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await post(c,token(keys[0]))).status_code==200
        for n in range(10):
            assert (await post(c,token(keys[1],kid="unknown-"+str(n)))).status_code==401
        assert calls==1
        current=1
        clock.now=2
        results=await asyncio.gather(*(post(c,token(keys[1],kid="key-b")) for _ in range(5)))
        assert all(r.status_code in (200,429) for r in results)
        assert any(r.status_code==200 for r in results) and calls==2
        assert (await post(c,token(keys[0]))).status_code==401


@pytest.mark.asyncio
async def test_expired_cache_fails_closed_on_jwks_outage(keys):
    clock=Clock()
    offline=False
    calls=0
    def handler(req):
        nonlocal calls
        calls+=1
        return httpx.Response(503) if offline else httpx.Response(200,json={"keys":[jwk(keys[0],"key-a")]})
    app=build(handler,clock=clock)
    async with app.router.lifespan_context(app),client(app) as c:
        t=token(keys[0])
        assert (await post(c,t)).status_code==200
        offline=True
        clock.now=21
        result=await post(c,t)
        assert result.status_code==503 and result.json()["error"]["code"]=="identity_unavailable"
        assert (await post(c,t)).status_code==503 and calls==2


@pytest.mark.asyncio
async def test_redirect_or_ambiguous_jwks_never_trusted(keys):
    for response in (httpx.Response(307,headers={"location":"https://untrusted.example.test/keys"}),
                     httpx.Response(200,json={"keys":[jwk(keys[0],"key-a"),jwk(keys[1],"key-a")]})):
        calls=[]
        def handler(req):
            calls.append(str(req.url))
            return response
        app=build(handler)
        async with app.router.lifespan_context(app),client(app) as c:
            assert (await post(c,token(keys[0]))).status_code==503
        assert calls==[JWKS]


@pytest.mark.asyncio
async def test_public_label_cannot_authorise_cloud_in_oidc_mode(keys):
    seen=[]
    def provider(req):
        seen.append(req.url.host)
        return httpx.Response(503)
    app=build(lambda req:httpx.Response(200,json={"keys":[jwk(keys[0],"key-a")]}),provider)
    async with app.router.lifespan_context(app),client(app) as c:
        assert (await post(c,token(keys[0]),classification="public")).status_code==503
    assert seen==["local"]


@pytest.mark.asyncio
async def test_health_scope_independent_of_inference_scope(keys):
    app=build(lambda req:httpx.Response(200,json={"keys":[jwk(keys[0],"key-a")]}))
    async with app.router.lifespan_context(app),client(app) as c:
        t=token(keys[0],changes={"scope":"aegis:inference"})
        assert (await post(c,t)).status_code==200
        assert (await c.get("/v1/provider-health",headers={"Authorization":"Bearer "+t})).status_code==403


def test_unsafe_identity_configuration_rejected():
    with pytest.raises(ValueError):
        OIDCSettings(ISSUER,AUD,"http://identity.example.test/keys")
    with pytest.raises(ValueError):
        create_app(auth_mode="oidc",oidc_settings=SETTINGS,tenant_policies=POLICIES,
                   tenants={"demo":Tenant("demo",True)})
    with pytest.raises(ValueError):
        create_app(auth_mode="oidc",oidc_settings=SETTINGS,tenant_policies={})
