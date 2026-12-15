"""Stable, redacted pre-stream API errors and server-generated request IDs."""
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel
from starlette.datastructures import MutableHeaders
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send


class ErrorDetail(BaseModel):
    code: str
    message: str
    request_id: str


class ErrorEnvelope(BaseModel):
    error: ErrorDetail


class GatewayError(HTTPException):
    def __init__(self, status: int, code: str, message: str, headers=None):
        super().__init__(status_code=status, detail=message, headers=headers)
        self.code = code


class RequestIDMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = str(uuid.uuid4())
        scope.setdefault("state", {})["request_id"] = request_id

        async def with_id(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)

        await self.app(scope, receive, with_id)


def error_response(request: Request, status: int, code: str, message: str, headers=None):
    request_id = request.state.request_id
    # Only headers intentionally set by gateway or framework are preserved.
    safe_headers = {k: v for k, v in (headers or {}).items()
                    if k.lower() in {"www-authenticate", "retry-after", "allow"}}
    safe_headers.update({"X-Request-ID": request_id, "Cache-Control": "no-store"})
    payload = ErrorEnvelope(error=ErrorDetail(code=code, message=message,
                                               request_id=request_id))
    return JSONResponse(payload.model_dump(), status_code=status, headers=safe_headers)


def install_error_handlers(app: FastAPI):
    app.add_middleware(RequestIDMiddleware)

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException):
        if isinstance(exc, GatewayError):
            return error_response(request, exc.status_code, exc.code, exc.detail, exc.headers)
        # Do not forward arbitrary exception detail.
        code, message = {
            404: ("not_found", "Resource not found"),
            405: ("method_not_allowed", "Method not allowed"),
        }.get(exc.status_code, ("http_error", "Request failed"))
        return error_response(request, exc.status_code, code, message, exc.headers)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        # FastAPI's default error details can echo user input (including prompts).
        return error_response(request, 422, "invalid_request", "Request does not match the supported API contract")
