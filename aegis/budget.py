"""PostgreSQL-backed conservative, tenant-scoped usage reservations."""
import asyncio
import ipaddress
import math
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import asyncpg

from aegis.errors import GatewayError

MAX = 2**63 - 1


def unavailable():
    return GatewayError(503, "budget_unavailable", "Usage accounting unavailable")


@dataclass(frozen=True)
class BudgetSettings:
    dsn: str = field(repr=False)
    price_version: str = "v1"
    timeout: float = 1.0

    def __post_init__(self):
        try:
            u = urlsplit(self.dsn)
            local = u.hostname == "localhost"
            if u.hostname and not local:
                try:
                    local = ipaddress.ip_address(u.hostname).is_loopback
                except ValueError:
                    pass
            valid = (u.scheme in {"postgresql","postgres"} and u.hostname
                     and not u.query and not u.fragment and u.path not in {"","/"}
                     and (u.port is None or u.port > 0))
        except (ValueError, TypeError):
            valid = False
        if (not valid or not self.price_version or len(self.price_version) > 128
                or not math.isfinite(self.timeout) or self.timeout <= 0):
            raise ValueError("Invalid PostgreSQL budget configuration")
        object.__setattr__(self, "_ssl", False if local else "verify-full")

    async def connect(self):
        return await asyncpg.create_pool(self.dsn, ssl=self._ssl, min_size=1, max_size=8,
                                         timeout=self.timeout, command_timeout=self.timeout)


@dataclass(frozen=True)
class Reservation:
    tenant: str
    request_key: uuid.UUID
    owner: uuid.UUID


class BudgetLedger:
    def __init__(self, pool, settings: BudgetSettings):
        self.pool = pool
        self.settings = settings

    async def ready(self):
        try:
            async with asyncio.timeout(self.settings.timeout):
                async with self.pool.acquire() as conn:
                    return bool(await conn.fetchval(
                        "SELECT to_regclass('aegis_budget') IS NOT NULL "
                        "AND to_regclass('aegis_price') IS NOT NULL "
                        "AND to_regclass('aegis_reservation') IS NOT NULL"))
        except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
            return False

    async def reserve(self, tenant, request_key, provider, model, estimated_prompt, max_tokens):
        """Reserve before dispatch; reject duplicate keys rather than replaying output."""
        if (type(estimated_prompt) is not int or type(max_tokens) is not int
                or not 0 <= estimated_prompt <= MAX or not 1 <= max_tokens <= MAX):
            raise ValueError("Invalid reservation estimate")
        tokens = estimated_prompt + max_tokens
        owner = uuid.uuid4()
        try:
            async with asyncio.timeout(self.settings.timeout):
                async with self.pool.acquire() as conn, conn.transaction():
                    budget = await conn.fetchrow(
                        "SELECT * FROM aegis_budget WHERE tenant=$1 FOR UPDATE", tenant)
                    if budget is None:
                        raise GatewayError(403, "budget_not_configured", "Tenant budget not configured")
                    duplicate = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM aegis_reservation WHERE tenant=$1 AND request_key=$2)",
                        tenant, request_key)
                    if duplicate:
                        raise GatewayError(409, "duplicate_request", "Request key already used")
                    price = await conn.fetchrow(
                        "SELECT * FROM aegis_price WHERE provider=$1 AND model=$2 AND version=$3",
                        provider, model, self.settings.price_version)
                    if price is None:
                        raise unavailable()
                    pr, cr = price["prompt_micros_per_token"], price["completion_micros_per_token"]
                    micros = estimated_prompt * pr + max_tokens * cr
                    if (tokens > budget["token_limit"] - budget["tokens_committed"]
                            or micros > budget["micro_limit"] - budget["micros_committed"]):
                        raise GatewayError(429, "budget_exhausted", "Tenant usage budget exhausted")
                    await conn.execute(
                        "INSERT INTO aegis_reservation (tenant,request_key,owner,provider,model,price_version,"
                        "prompt_rate,completion_rate,reserved_tokens,reserved_micros) "
                        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                        tenant,request_key,owner,provider,model,self.settings.price_version,pr,cr,tokens,micros)
                    await conn.execute(
                        "UPDATE aegis_budget SET tokens_committed=tokens_committed+$2,"
                        "micros_committed=micros_committed+$3 WHERE tenant=$1",tenant,tokens,micros)
            return Reservation(tenant,request_key,owner)
        except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
            raise unavailable() from None

    async def settle(self, reservation: Reservation, usage: dict | None):
        """Retain the reservation when usage is unknown; reconcile reported usage once."""
        prompt = completion = None
        if isinstance(usage, dict):
            p,c,t = (usage.get(k) for k in ("prompt_tokens","completion_tokens","total_tokens"))
            if all(type(n) is int and 0 <= n <= MAX for n in (p,c,t)) and p+c == t:
                prompt,completion = p,c
        try:
            async with asyncio.timeout(self.settings.timeout):
                async with self.pool.acquire() as conn, conn.transaction():
                    budget = await conn.fetchrow(
                        "SELECT * FROM aegis_budget WHERE tenant=$1 FOR UPDATE",reservation.tenant)
                    row = await conn.fetchrow(
                        "SELECT * FROM aegis_reservation WHERE tenant=$1 AND request_key=$2 AND owner=$3 FOR UPDATE",
                        reservation.tenant,reservation.request_key,reservation.owner)
                    if budget is None or row is None:
                        raise unavailable()
                    if row["state"] == "reconciled":
                        return
                    if prompt is None:
                        await conn.execute(
                            "UPDATE aegis_reservation SET state='ambiguous',updated_at=now() "
                            "WHERE tenant=$1 AND request_key=$2 AND owner=$3",
                            reservation.tenant,reservation.request_key,reservation.owner)
                        return
                    tokens = prompt + completion
                    micros = prompt*row["prompt_rate"] + completion*row["completion_rate"]
                    if micros > MAX:
                        raise unavailable()
                    # Overruns are recorded, not discarded. They block subsequent reservations.
                    await conn.execute(
                        "UPDATE aegis_budget SET tokens_committed=tokens_committed+$2,"
                        "micros_committed=micros_committed+$3 WHERE tenant=$1",
                        reservation.tenant,tokens-row["reserved_tokens"],micros-row["reserved_micros"])
                    await conn.execute(
                        "UPDATE aegis_reservation SET state='reconciled',actual_prompt=$4,"
                        "actual_completion=$5,actual_micros=$6,updated_at=now() "
                        "WHERE tenant=$1 AND request_key=$2 AND owner=$3",
                        reservation.tenant,reservation.request_key,reservation.owner,prompt,completion,micros)
        except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
            raise unavailable() from None


def estimate_prompt(messages):
    # Conservative byte-based estimate for ordinary byte-level tokenizers;
    # template/special-token overhead is an allowance, not a proven upper bound.
    return 256 + sum(len(m.content.encode("utf-8")) + 64 for m in messages)
