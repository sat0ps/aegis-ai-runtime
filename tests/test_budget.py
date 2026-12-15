"""Real PostgreSQL transactional tests with an isolated schema."""
import asyncio
import os
import uuid
from pathlib import Path

import asyncpg
import httpx
import pytest
import pytest_asyncio

from aegis.app import Provider, Tenant, create_app
from aegis.budget import BudgetLedger, BudgetSettings, Reservation
from aegis.errors import GatewayError
from aegis.mock import synthetic_completion


@pytest_asyncio.fixture
async def db():
    dsn=os.getenv("AEGIS_TEST_POSTGRES_DSN")
    if not dsn:
        if os.getenv("CI")=="true":
            pytest.fail("CI requires PostgreSQL")
        pytest.skip("Set AEGIS_TEST_POSTGRES_DSN")
    # Each test uses a dedicated schema with no destructive database-wide operations.
    schema="test_"+uuid.uuid4().hex
    admin=await asyncpg.connect(dsn)
    await admin.execute('CREATE SCHEMA '+schema)
    pool=await asyncpg.create_pool(dsn,min_size=1,max_size=8,server_settings={"search_path":schema})
    try:
        async with pool.acquire() as c:
            await c.execute(Path("migrations/001_budget.sql").read_text())
            await c.execute("INSERT INTO aegis_budget(tenant,token_limit,micro_limit) VALUES ('a',1000,1000),('b',1000,1000)")
            await c.execute("INSERT INTO aegis_price VALUES ('private','model','v1',1,2)")
        yield pool,BudgetSettings(dsn),schema
    finally:
        await pool.close()
        await admin.execute('DROP SCHEMA '+schema+' CASCADE')
        await admin.close()


async def reserve(ledger,tenant="a",key=None,prompt=100,completion=100):
    return await ledger.reserve(tenant,key or uuid.uuid4(),"private","model",prompt,completion)


@pytest.mark.asyncio
async def test_concurrent_budget_reservations(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    async def attempt():
        try:
            return await reserve(ledger)
        except GatewayError as e:
            assert e.status_code==429
    results=await asyncio.gather(*(attempt() for _ in range(12)))
    assert len([r for r in results if r])==3
    async with pool.acquire() as c:
        row=await c.fetchrow("SELECT * FROM aegis_budget WHERE tenant='a'")
        assert row["tokens_committed"]==600 and row["micros_committed"]==900


@pytest.mark.asyncio
async def test_duplicate_and_cross_tenant_isolation(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    key=uuid.uuid4()
    a=await reserve(ledger,key=key)
    with pytest.raises(GatewayError) as e:
        await reserve(ledger,key=key)
    assert e.value.status_code==409
    b=await reserve(ledger,tenant="b",key=key)
    with pytest.raises(GatewayError):
        await ledger.settle(Reservation("b",key,a.owner),{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0})
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM aegis_reservation WHERE state='reserved'")==2
    assert a.owner!=b.owner


@pytest.mark.asyncio
async def test_reconcile_once_and_keep_ambiguous(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    a=await reserve(ledger)
    await ledger.settle(a,None)
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT state FROM aegis_reservation WHERE request_key=$1",a.request_key)=="ambiguous"
        assert await c.fetchval("SELECT micros_committed FROM aegis_budget WHERE tenant='a'")==300
    usage={"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}
    await ledger.settle(a,usage)
    await ledger.settle(a,usage)
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT micros_committed FROM aegis_budget WHERE tenant='a'")==40
        assert await c.fetchval("SELECT tokens_committed FROM aegis_budget WHERE tenant='a'")==30


@pytest.mark.asyncio
async def test_failed_reserve_rolls_back(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    async with pool.acquire() as c:
        await c.execute("ALTER TABLE aegis_reservation ADD CONSTRAINT force_rollback CHECK (reserved_tokens < 1)")
    with pytest.raises(GatewayError) as e:
        await reserve(ledger)
    assert e.value.status_code==503
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT tokens_committed FROM aegis_budget WHERE tenant='a'")==0
        assert await c.fetchval("SELECT count(*) FROM aegis_reservation")==0


@pytest.mark.asyncio
async def test_failed_reconciliation_preserves_estimate(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    a=await reserve(ledger)
    async with pool.acquire() as c:
        await c.execute("ALTER TABLE aegis_reservation ADD CONSTRAINT forbid_settlement CHECK (state <> 'reconciled')")
    with pytest.raises(GatewayError):
        await ledger.settle(a,{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2})
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT micros_committed FROM aegis_budget WHERE tenant='a'")==300
        assert await c.fetchval("SELECT state FROM aegis_reservation WHERE request_key=$1",a.request_key)=="reserved"


@pytest.mark.asyncio
async def test_overrun_blocks_subsequent_reservation(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    a=await reserve(ledger)
    await ledger.settle(a,{"prompt_tokens":1100,"completion_tokens":1,"total_tokens":1101})
    with pytest.raises(GatewayError) as e:
        await reserve(ledger)
    assert e.value.status_code==429
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT tokens_committed FROM aegis_budget WHERE tenant='a'")==1101


@pytest.mark.asyncio
async def test_gateway_budget_duplicate_and_ambiguous_failure(db,monkeypatch):
    pool,settings,_=db
    # Keep the gateway's connection factory scoped to the isolated test schema.
    class TestSettings:
        price_version=settings.price_version
        timeout=settings.timeout
        async def connect(self):
            class BorrowedPool:
                def acquire(self): return pool.acquire()
                async def close(self): pass
            return BorrowedPool()
    calls=[]
    def handler(req):
        calls.append(req.url.host)
        if len(calls)==2:
            raise httpx.ReadError("synthetic ambiguous failure")
        return httpx.Response(200,json=synthetic_completion())
    app=create_app(providers=[Provider("private","http://private/v1","model",True)],
                   tenants={"key":Tenant("a",True)},transport=httpx.MockTransport(handler),
                   budget_settings=TestSettings())
    async with app.router.lifespan_context(app),httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),base_url="http://test") as c:
        body={"model":"engineering-assistant","messages":[{"role":"user","content":"test"}]}
        headers={"Authorization":"Bearer key","Idempotency-Key":str(uuid.uuid4())}
        assert (await c.post("/v1/chat/completions",json=body,headers=headers)).status_code==200
        assert (await c.post("/v1/chat/completions",json=body,headers=headers)).status_code==409
        headers["Idempotency-Key"]=str(uuid.uuid4())
        assert (await c.post("/v1/chat/completions",json=body,headers=headers)).status_code==503
        assert (await c.post("/v1/chat/completions",json={**body,"stream":True},headers=headers)).status_code==422
        assert len(calls)==2
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM aegis_reservation WHERE state='ambiguous'")==1
        assert await c.fetchval("SELECT micros_committed FROM aegis_budget WHERE tenant='a'")>0


@pytest.mark.asyncio
async def test_unpriced_provider_never_reserves(db):
    pool,settings,_=db
    ledger=BudgetLedger(pool,settings)
    with pytest.raises(GatewayError) as e:
        await ledger.reserve("a",uuid.uuid4(),"other","model",100,100)
    assert e.value.status_code==503
