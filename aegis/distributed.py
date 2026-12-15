"""Single-primary Redis admission with atomic, expiring ownership leases."""
import asyncio
import hashlib
import ipaddress
import json
import logging
import math
import re
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from redis.asyncio import Redis
from redis.exceptions import RedisError

from aegis.errors import GatewayError

log = logging.getLogger(__name__)

INITIALIZE = """
local value = redis.call('GET', KEYS[1])
if not value then
    redis.call('SET', KEYS[1], ARGV[1])
    return 1
end
if value == ARGV[1] then return 1 end
return 0
"""

ACQUIRE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
local global_existing = redis.call('ZSCORE', KEYS[2], ARGV[2])
local tenant_existing = redis.call('ZSCORE', KEYS[3], ARGV[2])
if global_existing or tenant_existing then
    if global_existing and tenant_existing and global_existing == tenant_existing then
        return 1
    end
    return -1
end
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[3]) or
   redis.call('ZCARD', KEYS[3]) >= tonumber(ARGV[4]) then
    return 0
end
local expiry = now + tonumber(ARGV[5])
redis.call('ZADD', KEYS[2], expiry, ARGV[2])
redis.call('ZADD', KEYS[3], expiry, ARGV[2])
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[5]) + 1000)
redis.call('PEXPIRE', KEYS[3], tonumber(ARGV[5]) + 1000)
return 1
"""

RELEASE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('ZREM', KEYS[3], ARGV[2])
return 1
"""


def unavailable():
    return GatewayError(503, "admission_unavailable", "Distributed admission unavailable")


@dataclass(frozen=True)
class RedisSettings:
    url: str = field(repr=False)
    namespace: str = "aegis"
    timeout: float = 0.5

    def __post_init__(self):
        try:
            parsed = urlsplit(self.url)
            host = parsed.hostname
            port = parsed.port
            local = host == "localhost"
            if host and not local:
                try:
                    local = ipaddress.ip_address(host).is_loopback
                except ValueError:
                    pass
            valid = (host and (port is None or port > 0)
                     and not parsed.query and not parsed.fragment
                     and not any(c.isspace() or ord(c) < 32 for c in self.url)
                     and (parsed.scheme == "rediss" or (parsed.scheme == "redis" and local)))
        except (ValueError, TypeError):
            valid = False
        if (not valid or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", self.namespace)
                or not math.isfinite(self.timeout) or self.timeout <= 0):
            raise ValueError("Invalid Redis admission configuration")

    def connect(self):
        tls = {"ssl_cert_reqs":"required", "ssl_check_hostname":True} if self.url.startswith("rediss://") else {}
        return Redis.from_url(self.url, decode_responses=True, protocol=2,
                              socket_timeout=self.timeout, socket_connect_timeout=self.timeout,
                              max_connections=32, **tls)


class RedisAdmission:
    """Fixed leases outlive a bounded inference; no local fallback or renewal."""

    def __init__(self, client, settings: RedisSettings, tenant_limits: dict[str, int],
                 global_limit: int, lease_ttl_ms: int):
        if (type(global_limit) is not int or global_limit < 1
                or type(lease_ttl_ms) is not int or lease_ttl_ms < 1
                or any(type(n) is not int or n < 1 for n in tenant_limits.values())):
            raise ValueError("Invalid distributed admission limits")
        self.client = client
        self.settings = settings
        self.tenant_limits = dict(tenant_limits)
        self.global_limit = global_limit
        self.lease_ttl_ms = lease_ttl_ms
        self.prefix = "aegis:{" + settings.namespace + "}:"
        self.config_key = self.prefix + "policy"
        self.global_key = self.prefix + "global"
        # Configuration mismatch fails closed across independently deployed replicas.
        encoded = json.dumps({"version":1, "tenant_limits":tenant_limits,
                              "global_limit":global_limit, "lease_ttl_ms":lease_ttl_ms},
                             sort_keys=True, separators=(",",":"))
        self.fingerprint = hashlib.sha256(encoded.encode()).hexdigest()

    def tenant_key(self, tenant):
        return self.prefix + "tenant:" + hashlib.sha256(tenant.encode()).hexdigest()

    async def initialize(self):
        try:
            async with asyncio.timeout(self.settings.timeout):
                result = await self.client.eval(INITIALIZE, 1, self.config_key, self.fingerprint)
            if result != 1:
                raise unavailable()
        except (RedisError, TimeoutError):
            raise unavailable() from None

    async def ready(self):
        try:
            async with asyncio.timeout(self.settings.timeout):
                return await self.client.get(self.config_key) == self.fingerprint
        except (RedisError, TimeoutError):
            return False

    async def acquire(self, tenant: str):
        if tenant not in self.tenant_limits:
            raise unavailable()
        token = uuid.uuid4().hex
        tenant_key = self.tenant_key(tenant)
        try:
            async with asyncio.timeout(self.settings.timeout):
                result = await self.client.eval(
                    ACQUIRE, 3, self.config_key, self.global_key, tenant_key,
                    self.fingerprint, token, self.global_limit, self.tenant_limits[tenant],
                    self.lease_ttl_ms)
        except (RedisError, TimeoutError):
            # A lost response could leave an acquired lease. Do not dispatch
            # inference; the lease expires conservatively.
            raise unavailable() from None
        if result == 0:
            return None
        if result != 1:
            raise unavailable()
        released = False

        async def release():
            nonlocal released
            if released:
                return
            released = True
            try:
                async with asyncio.timeout(self.settings.timeout):
                    await self.client.eval(RELEASE, 3, self.config_key, self.global_key,
                                           tenant_key, self.fingerprint, token)
            except (RedisError, TimeoutError):
                # Capacity remains reserved until expiry. Never delete a
                # different request's lease or fail open after a release error.
                log.warning("Distributed admission release unavailable; lease will expire")

        return release
