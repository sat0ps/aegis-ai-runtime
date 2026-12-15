"""Validated text-only OpenAI-compatible response subset."""
from collections.abc import AsyncIterator
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator


class ProviderProtocolError(ValueError):
    """Generic error; do not include upstream payloads in logs or responses."""


class Contract(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")


Finish = Literal["stop", "length", "content_filter"]


class Usage(Contract):
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    total_tokens: int = Field(ge=0)

    @model_validator(mode="after")
    def consistent_total(self):
        if self.total_tokens != self.prompt_tokens + self.completion_tokens:
            raise ValueError("Inconsistent token total")
        return self


class Envelope(Contract):
    id: str = Field(min_length=1)
    created: int = Field(ge=0)
    model: str = Field(min_length=1)


class TextMessage(Contract):
    role: Literal["assistant"]
    content: str
    tool_calls: None = None
    function_call: None = None


class TextChoice(Contract):
    index: Literal[0]
    message: TextMessage
    finish_reason: Finish


class CompletionResponse(Envelope):
    object: Literal["chat.completion"]
    choices: list[TextChoice] = Field(min_length=1, max_length=1)
    usage: Usage | None = None


class Delta(Contract):
    role: Literal["assistant"] | None = None
    content: str | None = None
    tool_calls: None = None
    function_call: None = None


class ChunkChoice(Contract):
    index: Literal[0]
    delta: Delta
    finish_reason: Finish | None


class CompletionChunk(Envelope):
    object: Literal["chat.completion.chunk"]
    choices: list[ChunkChoice] = Field(max_length=1)
    usage: Usage | None = None


def validate_completion(raw: bytes | bytearray, alias: str) -> dict:
    try:
        response = CompletionResponse.model_validate_json(raw)
    except ValidationError:
        raise ProviderProtocolError("Invalid provider completion") from None
    return response.model_copy(update={"model": alias}).model_dump(exclude_none=True)


async def validated_sse(chunks: AsyncIterator[bytes], alias: str,
                        event_limit: int = 65536) -> AsyncIterator[bytes]:
    """Incrementally parse LF/CRLF, data-only SSE and comments; emit validated events."""
    buffer = bytearray()
    data: list[bytes] = []
    event_size = 0
    finished = False
    done = False
    usage_seen = False
    identity = None
    async for chunk in chunks:
        buffer.extend(chunk)
        while (pos := buffer.find(b"\n")) >= 0:
            line = bytes(buffer[:pos])
            del buffer[:pos + 1]
            if line.endswith(b"\r"):
                line = line[:-1]
            event_size += pos + 1
            if event_size > event_limit:
                raise ProviderProtocolError("SSE event exceeds limit")
            if not line:
                event_size = 0
                if not data:
                    continue
                payload = b"\n".join(data)
                data.clear()
                if done:
                    raise ProviderProtocolError("Data after terminal SSE event")
                if payload == b"[DONE]":
                    if not finished:
                        raise ProviderProtocolError("SSE terminated without finish reason")
                    done = True
                    continue
                try:
                    event = CompletionChunk.model_validate_json(payload)
                except ValidationError:
                    raise ProviderProtocolError("Invalid provider SSE chunk") from None
                key = (event.id, event.model, event.created)
                if identity is None:
                    identity = key
                if key != identity:
                    raise ProviderProtocolError("Inconsistent SSE identity")
                if event.choices:
                    if finished or event.usage is not None:
                        raise ProviderProtocolError("Unexpected choice or usage event")
                    finished = event.choices[0].finish_reason is not None
                else:
                    if not finished or usage_seen or event.usage is None:
                        raise ProviderProtocolError("Unexpected SSE usage event")
                    usage_seen = True
                event = event.model_copy(update={"model": alias})
                # Keep null finish_reason for in-progress choices. Drop only
                # unrecognised fields through the typed model.
                yield b"data: " + event.model_dump_json().encode("utf-8") + b"\n\n"
            elif line.startswith(b":"):
                # Comments are accepted but not relayed or counted as completion.
                pass
            elif line.startswith(b"data:"):
                value = line[5:]
                data.append(value[1:] if value.startswith(b" ") else value)
            else:
                raise ProviderProtocolError("Unsupported SSE field")
        if event_size + len(buffer) > event_limit:
            raise ProviderProtocolError("SSE event exceeds limit")
    if buffer or data or not done:
        raise ProviderProtocolError("Truncated provider SSE stream")
    yield b"data: [DONE]\n\n"
