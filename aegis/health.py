"""Opt-in, bounded OpenAI-compatible model-list observations."""
import asyncio
import json
import math
import time
from dataclasses import dataclass

import httpx

from aegis.lifecycle import bounded_bytes, close_response


@dataclass(frozen=True)
class Observation:
    available: bool
    checked_at: float


class ModelHealth:
    def __init__(self, providers, *, interval=15.0, timeout=2.0, max_age=45.0,
                 clock=time.monotonic, max_bytes=65536):
        if (not all(math.isfinite(x) and x > 0 for x in (interval, timeout, max_age))
                or max_age <= interval or max_bytes < 1):
            raise ValueError("Invalid model health configuration")
        self.providers = tuple(providers)
        self.interval = interval
        self.timeout = timeout
        self.max_age = max_age
        self.clock = clock
        self.max_bytes = max_bytes
        self.observations = {}
        self._lock = asyncio.Lock()

    def status(self, name: str) -> str:
        obs = self.observations.get(name)
        if obs is None:
            return "unknown"
        if self.clock() - obs.checked_at > self.max_age:
            return "stale"
        return "available" if obs.available else "unavailable"

    def usable(self, name: str) -> bool:
        return self.status(name) == "available"

    async def _probe(self, client: httpx.AsyncClient, provider) -> None:
        response = None
        available = False
        try:
            async with asyncio.timeout(self.timeout):
                headers = {"Accept": "application/json"}
                if provider.key:
                    headers["Authorization"] = "Bearer " + provider.key
                request = client.build_request("GET", provider.url.rstrip("/") + "/models",
                                               headers=headers)
                response = await client.send(request, stream=True, follow_redirects=False)
                if response.status_code == 200:
                    raw = bytearray()
                    async for part in bounded_bytes(response, self.max_bytes):
                        raw.extend(part)
                    data = json.loads(raw)
                    if isinstance(data, dict) and isinstance(data.get("data"), list):
                        available = any(isinstance(item, dict) and item.get("id") == provider.model
                                        for item in data["data"])
        except (TimeoutError, httpx.RequestError, ValueError):
            pass
        finally:
            if response is not None:
                await close_response(response)
        self.observations[provider.name] = Observation(available, self.clock())

    async def probe_once(self, client: httpx.AsyncClient) -> None:
        async with self._lock:
            # Fixed-width batches avoid an unbounded number of probe tasks.
            for offset in range(0, len(self.providers), 4):
                await asyncio.gather(*(self._probe(client, p)
                                       for p in self.providers[offset:offset + 4]))

    async def run(self, client: httpx.AsyncClient) -> None:
        while True:
            await asyncio.sleep(self.interval)
            await self.probe_once(client)
