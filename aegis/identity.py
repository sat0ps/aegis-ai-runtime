"""Narrow RFC 9068-style RS256 access token verification.

All trust anchors and tenant policy mappings are operator configuration.
No token-provided URLs, keys, algorithms or authorization policies are used.
"""
import asyncio
import json
import math
import os
import re
import time
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from jwt.algorithms import RSAAlgorithm

from aegis.errors import GatewayError
from aegis.lifecycle import bounded_bytes, close_response

TOKEN_RE = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
KID_RE = re.compile(r"[A-Za-z0-9._~-]{1,128}")
AUTH_CHALLENGE = {"WWW-Authenticate": "Bearer"}


def invalid():
    return GatewayError(401, "invalid_access_token", "Invalid access token",
                        headers=AUTH_CHALLENGE)


def unavailable():
    return GatewayError(503, "identity_unavailable", "Identity verification unavailable")


def https_endpoint(value):
    try:
        url = urlsplit(value)
        return bool(url.scheme == "https" and url.hostname and url.username is None
                    and url.password is None and not url.query and not url.fragment
                    and not any(c.isspace() or ord(c) < 32 for c in value)
                    and (url.port is None or url.port > 0))
    except (TypeError, ValueError):
        return False


@dataclass(frozen=True)
class OIDCSettings:
    issuer: str
    audience: str
    jwks_url: str
    tenant_claim: str = "tenant_id"
    cache_ttl: float = 300.0
    min_refresh: float = 5.0
    timeout: float = 2.0
    max_token_lifetime: int = 3600

    def __post_init__(self):
        if not https_endpoint(self.issuer) or not https_endpoint(self.jwks_url):
            raise ValueError("OIDC issuer and JWKS must be configured HTTPS URLs")
        if (not self.audience or not self.tenant_claim
                or self.tenant_claim in {"iss","aud","exp","iat","nbf","jti","sub","scope","client_id"}):
            raise ValueError("Invalid OIDC audience or tenant claim")
        if (not all(math.isfinite(x) and x > 0 for x in (self.cache_ttl,self.min_refresh,self.timeout))
                or self.min_refresh >= self.cache_ttl
                or type(self.max_token_lifetime) is not int or self.max_token_lifetime < 1):
            raise ValueError("Invalid identity cache or token lifetime settings")

    @classmethod
    def from_env(cls):
        return cls(issuer=os.getenv("AEGIS_OIDC_ISSUER", ""),
                   audience=os.getenv("AEGIS_OIDC_AUDIENCE", ""),
                   jwks_url=os.getenv("AEGIS_OIDC_JWKS_URL", ""),
                   tenant_claim=os.getenv("AEGIS_OIDC_TENANT_CLAIM", "tenant_id"))


class JWKSVerifier:
    """Bounded cache with single-flight refresh and a global refresh cooldown."""

    def __init__(self, settings: OIDCSettings, clock=time.monotonic):
        self.settings = settings
        self.clock = clock
        self.keys: dict[str, RSAPublicKey] = {}
        self.expires = float("-inf")
        self.last_attempt = float("-inf")
        self.lock = asyncio.Lock()

    async def refresh(self, client: httpx.AsyncClient):
        self.last_attempt = self.clock()
        response = None
        try:
            async with asyncio.timeout(self.settings.timeout):
                request = client.build_request("GET", self.settings.jwks_url,
                                               headers={"Accept": "application/json"})
                response = await client.send(request, stream=True, follow_redirects=False)
                if response.status_code != 200:
                    raise ValueError("JWKS fetch unsuccessful")
                raw = bytearray()
                async for part in bounded_bytes(response, 131072):
                    raw.extend(part)
                data = json.loads(raw)
                items = data.get("keys") if isinstance(data, dict) else None
                if not isinstance(items, list) or not 1 <= len(items) <= 64:
                    raise ValueError("Invalid JWKS")
                keys = {}
                seen = set()
                for item in items:
                    if not isinstance(item, dict):
                        raise ValueError("Invalid JWKS entry")
                    kid = item.get("kid")
                    if not isinstance(kid, str) or not KID_RE.fullmatch(kid):
                        continue
                    if kid in seen:
                        raise ValueError("Ambiguous JWKS key identifier")
                    seen.add(kid)
                    if (item.get("kty") != "RSA" or item.get("alg", "RS256") != "RS256"
                            or item.get("use", "sig") != "sig"
                            or ("key_ops" in item and item["key_ops"] != ["verify"])):
                        continue
                    if any(field in item for field in ("d","p","q","dp","dq","qi","oth")):
                        raise ValueError("Private key material in JWKS")
                    n, e = item.get("n"), item.get("e")
                    if (not isinstance(n, str) or not 1 <= len(n) <= 1024
                            or not isinstance(e, str) or not 1 <= len(e) <= 8):
                        raise ValueError("Invalid RSA key")
                    key = RSAAlgorithm.from_jwk({"kty":"RSA","n":n,"e":e})
                    if not isinstance(key, RSAPublicKey) or not 2048 <= key.key_size <= 4096:
                        raise ValueError("Unsupported RSA key size")
                    keys[kid] = key
                if not keys:
                    raise ValueError("No supported signing keys")
                self.keys = keys
                self.expires = self.clock() + self.settings.cache_ttl
        except (TimeoutError, httpx.RequestError, ValueError, TypeError, KeyError,
                OverflowError, RecursionError, jwt.PyJWTError):
            self.keys = {}
            self.expires = float("-inf")
            raise unavailable() from None
        finally:
            if response is not None:
                await close_response(response)

    async def resolve(self, client: httpx.AsyncClient, kid: str):
        if self.clock() < self.expires and kid in self.keys:
            return self.keys[kid]
        async with self.lock:
            if self.clock() < self.expires and kid in self.keys:
                return self.keys[kid]
            if self.clock() - self.last_attempt >= self.settings.min_refresh:
                await self.refresh(client)
            if self.clock() >= self.expires:
                raise unavailable()
            if kid not in self.keys:
                raise invalid()
            return self.keys[kid]

    async def verify(self, client: httpx.AsyncClient, authorization: str,
                     required_scope: str) -> str:
        if not authorization.startswith("Bearer ") or len(authorization) > 8199:
            raise invalid()
        token = authorization[7:]
        if not TOKEN_RE.fullmatch(token):
            raise invalid()
        try:
            header = jwt.get_unverified_header(token)
            kid = header.get("kid")
            typ = header.get("typ")
            if (header.get("alg") != "RS256" or not isinstance(typ, str)
                    or typ.lower() not in {"at+jwt", "application/at+jwt"}
                    or not isinstance(kid, str) or not KID_RE.fullmatch(kid)
                    or any(k in header for k in ("jku","jwk","x5u","crit","b64"))):
                raise ValueError("Unsupported token header")
        except (ValueError, TypeError, RecursionError, jwt.PyJWTError):
            raise invalid() from None
        key = await self.resolve(client, kid)
        try:
            claims = jwt.decode(token, key=key, algorithms=["RS256"],
                                issuer=self.settings.issuer, audience=self.settings.audience,
                                options={"require":["iss","aud","exp","iat","sub","jti","client_id"],
                                         "strict_aud":True})
            if (claims["iss"] != self.settings.issuer or claims["aud"] != self.settings.audience
                    or any(type(claims[k]) is not int for k in ("iat","exp"))
                    or ("nbf" in claims and type(claims["nbf"]) is not int)
                    or not 0 < claims["exp"] - claims["iat"] <= self.settings.max_token_lifetime
                    or any(not isinstance(claims[k],str) or not claims[k] for k in ("sub","jti","client_id"))):
                raise ValueError("Unsupported access token claims")
        except (ValueError, TypeError, OverflowError, RecursionError, jwt.PyJWTError):
            raise invalid() from None
        scopes = claims.get("scope")
        tenant = claims.get(self.settings.tenant_claim)
        if (not isinstance(scopes, str) or required_scope not in scopes.split()
                or not isinstance(tenant, str) or not tenant or len(tenant) > 128):
            raise GatewayError(403, "insufficient_scope", "Access not authorised")
        return tenant
