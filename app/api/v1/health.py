from fastapi import APIRouter
from sqlalchemy import text

from app.api.deps import SessionDep

router = APIRouter(tags=["system"])


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: процесс жив, зависимости не проверяем."""
    return {"status": "ok"}


@router.get("/ready")
async def ready(session: SessionDep) -> dict[str, str]:
    """Readiness: БД доступна, можно принимать трафик."""
    await session.execute(text("SELECT 1"))
    return {"status": "ready"}
