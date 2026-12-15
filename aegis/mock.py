"""Deterministic synthetic provider. Not an LLM."""
import json
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()


def synthetic_completion(model="synthetic", content="Synthetic response"):
    return {"id":"synthetic-1", "object":"chat.completion", "created":0, "model":model,
            "choices":[{"index":0, "message":{"role":"assistant", "content":content},
                        "finish_reason":"stop"}],
            "usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}


def synthetic_chunk(model="synthetic", content="Synthetic response", finish_reason=None):
    return {"id":"synthetic-1", "object":"chat.completion.chunk", "created":0, "model":model,
            "choices":[{"index":0, "delta":{"content":content}, "finish_reason":finish_reason}]}


def sse(event):
    return b"data: " + json.dumps(event).encode("utf-8") + b"\n\n"


@app.post("/v1/chat/completions")
async def complete(request: Request):
    body = await request.json()
    if body.get("stream"):
        async def chunks():
            yield sse(synthetic_chunk(body["model"]))
            yield sse(synthetic_chunk(body["model"], "", "stop"))
            yield b"data: [DONE]\n\n"
        return StreamingResponse(chunks(), media_type="text/event-stream")
    return synthetic_completion(body["model"])
