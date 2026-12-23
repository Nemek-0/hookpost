"""Фейковый получатель вебхуков: для e2e-тестов и живой демки.

SINK_FAIL_FIRST=N — первые N запросов к каждому event_id отвечают 500,
чтобы проверить ретраи. Статистика доступна на GET /received.
"""

import os
from collections import Counter

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="Hookpost sink")

FAIL_FIRST = int(os.getenv("SINK_FAIL_FIRST", "0"))

_attempts: Counter[str] = Counter()
_delivered: Counter[str] = Counter()


@app.post("/hook")
async def hook(request: Request) -> JSONResponse:
    body = await request.json()
    event_id = str(body.get("id", "unknown"))
    _attempts[event_id] += 1

    if _attempts[event_id] <= FAIL_FIRST:
        return JSONResponse({"error": "injected failure"}, status_code=500)

    _delivered[event_id] += 1
    return JSONResponse({"ok": True})


@app.get("/received")
async def received() -> dict[str, dict[str, int]]:
    return {"delivered": dict(_delivered), "attempts": dict(_attempts)}
