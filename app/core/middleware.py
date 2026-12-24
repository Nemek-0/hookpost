"""ASGI-мидлвари: X-Request-ID + контекст structlog, лог запроса и лимит размера тела."""

import time
from uuid import uuid4

import structlog
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import settings

log = structlog.get_logger(__name__)

REQUEST_ID_HEADER = "X-Request-ID"
MAX_REQUEST_ID_LEN = 64


async def _send_json(send: Send, status_code: int, detail: str) -> None:
    body = b'{"detail":"' + detail.encode() + b'"}'
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


class BodySizeLimitMiddleware:
    """Не даёт принять тело запроса больше max_request_body_bytes (413).

    Сначала проверяет Content-Length (без чтения тела), затем дочитывает тело до
    предела и отдаёт его приложению как обычный ASGI-запрос. Chunked-запрос без
    Content-Length тоже не может залить мегабайты в JSONB. Тело в пределах лимита
    буферизуется (до 1 МиБ) — FastAPI всё равно читает его целиком в память.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        limit = settings.max_request_body_bytes
        if scope["type"] != "http" or limit <= 0:
            await self.app(scope, receive, send)
            return

        content_length = Headers(scope=scope).get("content-length")
        if content_length is not None:
            try:
                declared = int(content_length)
            except ValueError:
                declared = 0
            if declared > limit:
                await _send_json(send, 413, "Request body too large")
                return

        chunks: list[bytes] = []
        total = 0
        more_body = True
        disconnect: Message | None = None
        while more_body:
            message = await receive()
            if message["type"] != "http.request":
                disconnect = message  # http.disconnect до конца тела
                break
            chunk = message.get("body", b"")
            total += len(chunk)
            if total > limit:
                await _send_json(send, 413, "Request body too large")
                return
            chunks.append(chunk)
            more_body = bool(message.get("more_body", False))

        body = b"".join(chunks)
        replayed = False

        async def replay_receive() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": body, "more_body": False}
            if disconnect is not None:
                return disconnect
            return await receive()

        await self.app(scope, replay_receive, send)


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
