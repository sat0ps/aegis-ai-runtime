"""Typed transport boundary for configured OpenAI-compatible providers."""
from dataclasses import dataclass, field
from typing import Literal, Protocol
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, Field


class Message(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1, max_length=16000)


class ProviderRequest(BaseModel):
    model: str
    messages: list[Message]
    stream: bool = False
    max_tokens: int = Field(default=128, ge=1, le=512)


@dataclass(frozen=True)
class Provider:
    name: str
    url: str
    model: str
    private: bool
    key: str = field(default="", repr=False)

    def __post_init__(self):
        # These are operator-configured URLs, never selected by a caller.
        try:
            parsed = urlsplit(self.url)
            valid = (parsed.scheme in ("http", "https") and parsed.hostname
                     and parsed.username is None and parsed.password is None
                     and not parsed.query and not parsed.fragment
                     and not any(c.isspace() for c in self.url))
            _ = parsed.port
        except ValueError:
            valid = False
        if not valid or not self.name or not self.model:
            raise ValueError("Invalid provider configuration")


class ProviderAdapter(Protocol):
    async def open(self, client: httpx.AsyncClient,
                   request: ProviderRequest) -> httpx.Response:
        """Return an unread streaming response; caller owns cleanup."""
        ...


class OpenAIAdapter:
    def __init__(self, provider: Provider):
        self.provider = provider

    async def open(self, client: httpx.AsyncClient,
                   request: ProviderRequest) -> httpx.Response:
        payload = request.model_copy(update={"model": self.provider.model})
        headers = {"Accept": "text/event-stream" if request.stream else "application/json"}
        if self.provider.key:
            headers["Authorization"] = "Bearer " + self.provider.key
        # Do not forward caller headers, credentials, policy fields or model alias.
        upstream = client.build_request("POST", self.provider.url.rstrip("/") + "/chat/completions",
                                        json=payload.model_dump(), headers=headers)
        return await client.send(upstream, stream=True, follow_redirects=False)
