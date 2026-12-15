"""Process-local admission and bounded upstream response lifecycle."""
import asyncio
import inspect
import logging
from collections.abc import AsyncIterator, Awaitable, Callable

import httpx
from starlette.responses import StreamingResponse
from aegis.contracts import ProviderProtocolError

log = logging.getLogger(__name__)


class Admission:
    """Fail-fast admission; acquire/release run on one event loop without awaits."""

    def __init__(self, tenant_limits: dict[str, int], global_limit: int):
        if global_limit < 1 or any(n < 1 for n in tenant_limits.values()):
            raise ValueError("Admission limits must be positive")
        self.tenant_limits = dict(tenant_limits)
        self.global_limit = global_limit
        self.active = 0
        self.by_tenant = dict.fromkeys(tenant_limits, 0)

    def acquire(self, tenant: str) -> Callable[[], None] | None:
        if self.active >= self.global_limit or self.by_tenant[tenant] >= self.tenant_limits[tenant]:
            return None
        self.active += 1
        self.by_tenant[tenant] += 1
        released = False

        def release() -> None:
            nonlocal released
            if not released:
                released = True
                self.active -= 1
                self.by_tenant[tenant] -= 1

        return release


async def release_admission(release: Callable[[], None | Awaitable[None]]) -> None:
    result = release()
    if inspect.isawaitable(result):
        await result


class ResponseTooLarge(ValueError):
    pass


async def bounded_bytes(response: httpx.Response, limit: int):
    """Cap decoded bytes, including responses with no Content-Length."""
    size = 0
    async for chunk in response.aiter_bytes():
        size += len(chunk)
        if size > limit:
            raise ResponseTooLarge("Upstream response exceeded configured limit")
        yield chunk


async def close_response(response: httpx.Response) -> None:
    """Allow a small, separately bounded cleanup budget after deadline expiry."""
    try:
        await asyncio.wait_for(response.aclose(), timeout=0.5)
    except Exception:
        log.warning("Upstream response cleanup failed")


class BoundedStream(StreamingResponse):
    """Own the upstream response and admission lease for the ASGI lifetime."""

    def __init__(self, upstream: httpx.Response, *, deadline: float, limit: int,
                 release: Callable[[], None | Awaitable[None]], audit: Callable[[str], None],
                 transform: Callable[[AsyncIterator[bytes]], AsyncIterator[bytes]] | None = None, **kwargs):
        self.upstream = upstream
        self.deadline = deadline
        self.release = release
        self.audit = audit
        self.exhausted = False
        self.upstream_failed = False

        async def relay():
            try:
                chunks = bounded_bytes(upstream, limit)
                async for chunk in transform(chunks) if transform else chunks:
                    yield chunk
                self.exhausted = True
            except (httpx.RequestError, ResponseTooLarge, ProviderProtocolError):
                self.upstream_failed = True
                raise

        super().__init__(relay(), **kwargs)

    async def __call__(self, scope, receive, send):
        outcome = "stream_interrupted"
        try:
            async with asyncio.timeout_at(self.deadline):
                await super().__call__(scope, receive, send)
            outcome = "stream_closed" if self.exhausted else "stream_interrupted"
        except TimeoutError:
            outcome = "stream_deadline"
            # Headers may already be committed. Abort rather than invent a 504
            # response or replay a partially delivered completion.
            raise
        finally:
            try:
                await close_response(self.upstream)
            finally:
                try:
                    await release_admission(self.release)
                finally:
                    self.audit('upstream_stream_error' if self.upstream_failed else outcome)
