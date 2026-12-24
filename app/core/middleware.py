"""ASGI-мидлварь: X-Request-ID, контекст structlog и лог завершения запроса."""

import time
from uuid import uuid4

import structlog
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

log = structlog.get_logger(__name__)

REQUEST_ID_HEADER = "X-Request-ID"
MAX_REQUEST_ID_LEN = 64


class RequestContextMiddleware:
    """Пробрасывает X-Request-ID (или генерирует свой) через все логи запроса.

    request_id кладётся в structlog contextvars, поэтому любое событие внутри
    обработчика (event.accepted, ошибки, воркер в будущем) несёт его в логе.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        request_id = headers.get(REQUEST_ID_HEADER, "").strip()
        if not request_id or len(request_id) > MAX_REQUEST_ID_LEN:
            request_id = uuid4().hex

        method: str = scope["method"]
        path: str = scope["path"]
        started = time.perf_counter()
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                raw_headers = list(message.get("headers", []))
                raw_headers.append((b"x-request-id", request_id.encode("latin-1")))
                message = {**message, "headers": raw_headers}
            await send(message)

        scope.setdefault("state", {})["request_id"] = request_id
        with structlog.contextvars.bound_contextvars(request_id=request_id):
            try:
                await self.app(scope, receive, send_wrapper)
            except Exception:
                log.exception("request.failed", method=method, path=path)
                raise
            log.info(
                "request.completed",
                method=method,
                path=path,
                status_code=status_code,
                duration_ms=int((time.perf_counter() - started) * 1000),
            )
