"""Bounded process-local drain of admitted HTTP inference lifetimes."""
import asyncio
import math

from starlette.requests import Request
from aegis.errors import error_response


class DrainController:
    def __init__(self, timeout: float = 10.0, cancel_grace: float = 1.0):
        if not math.isfinite(timeout) or timeout < 0 or not math.isfinite(cancel_grace) or cancel_grace <= 0:
            raise ValueError("Invalid drain time budget")
        self.timeout = timeout
        self.cancel_grace = cancel_grace
        self.accepting = True
        self.tasks: set[asyncio.Task] = set()
        self._lock = asyncio.Lock()

    def begin(self) -> None:
        self.accepting = False

    async def stop(self) -> int:
        """Withdraw admission, allow work to finish, then cancel remaining tasks.

        Return count of tasks still running after the cancellation grace period.
        Cooperative cancellation is required; callers must not claim forced cleanup.
        """
        self.begin()
        async with self._lock:
            pending = self.tasks - {asyncio.current_task()}
            if pending:
                _, pending = await asyncio.wait(pending, timeout=self.timeout)
            for task in pending:
                task.cancel()
            if pending:
                _, pending = await asyncio.wait(pending, timeout=self.cancel_grace)
            return len(pending)


class DrainMiddleware:
    def __init__(self, app, controller: DrainController):
        self.app = app
        self.controller = controller

    async def __call__(self, scope, receive, send):
        if (scope["type"] != "http" or scope.get("path") != "/v1/chat/completions"
                or scope.get("method") != "POST"):
            await self.app(scope, receive, send)
            return
        if not self.controller.accepting:
            response = error_response(Request(scope), 503, "gateway_draining",
                                      "Gateway is draining", {"Retry-After": "1"})
            await response(scope, receive, send)
            return
        task = asyncio.current_task()
        self.controller.tasks.add(task)
        try:
            await self.app(scope, receive, send)
        finally:
            self.controller.tasks.discard(task)
