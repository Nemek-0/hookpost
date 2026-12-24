from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import func, select

from app.api.deps import SessionDep, TenantDep
from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from app.models.event import Event
from app.schemas.stats import StatsOut

router = APIRouter(prefix="/stats", tags=["stats"])


def _as_utc(value: datetime) -> datetime:
    """Naive-дату считаем UTC, aware — приводим к UTC (сравнение с timestamptz)."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


@router.get("", response_model=StatsOut)
async def get_stats(
    session: SessionDep,
    tenant: TenantDep,
    since: datetime | None = Query(
        default=None, description="Начало периода (ISO 8601); по умолчанию until - 24h"
    ),
    until: datetime | None = Query(default=None, description="Конец периода; по умолчанию now"),
) -> StatsOut:
    """Сводка за период: события, доставки по статусам, success rate, p95 попытки.

    Доставки и события учитываются по created_at в [since, until]; попытки — по
    delivery_attempts.created_at в том же окне. success_rate = succeeded / (succeeded + failed)
    среди доставок периода (None, пока нет завершённых).
    """
    until_dt = _as_utc(until) if until is not None else datetime.now(UTC)
    since_dt = _as_utc(since) if since is not None else until_dt - timedelta(hours=24)
    if since_dt >= until_dt:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "since must be earlier than until"
        )

    events_count = (
        await session.scalar(
            select(func.count())
            .select_from(Event)
            .where(
                Event.tenant_id == tenant.id,
                Event.created_at >= since_dt,
                Event.created_at <= until_dt,
            )
        )
        or 0
    )

    status_rows = (
        await session.execute(
            select(Delivery.status, func.count())
            .join(Event, Event.id == Delivery.event_id)
            .where(
                Event.tenant_id == tenant.id,
                Delivery.created_at >= since_dt,
                Delivery.created_at <= until_dt,
            )
            .group_by(Delivery.status)
        )
    ).all()
    by_status: dict[DeliveryStatus, int] = {row[0]: row[1] for row in status_rows}

    succeeded = by_status.get(DeliveryStatus.succeeded, 0)
    failed = by_status.get(DeliveryStatus.failed, 0)
    in_flight = sum(
        by_status.get(s, 0)
        for s in (DeliveryStatus.pending, DeliveryStatus.retrying, DeliveryStatus.delivering)
    )
    deliveries_count = sum(by_status.values())
    finished = succeeded + failed
    success_rate = round(succeeded / finished, 4) if finished else None

    attempts_count, p95_raw = (
        await session.execute(
            select(
                func.count(DeliveryAttempt.id),
                func.percentile_cont(0.95).within_group(DeliveryAttempt.duration_ms),
            )
            .join(Delivery, Delivery.id == DeliveryAttempt.delivery_id)
            .join(Event, Event.id == Delivery.event_id)
            .where(
                Event.tenant_id == tenant.id,
                DeliveryAttempt.created_at >= since_dt,
                DeliveryAttempt.created_at <= until_dt,
            )
        )
    ).one()

    return StatsOut(
        since=since_dt,
        until=until_dt,
        events=events_count,
        deliveries=deliveries_count,
        succeeded=succeeded,
        failed=failed,
        in_flight=in_flight,
        success_rate=success_rate,
        attempts=attempts_count,
        p95_attempt_ms=round(float(p95_raw), 1) if p95_raw is not None else None,
    )
