import base64
import binascii
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import Select, and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import SessionDep, TenantDep
from app.models.delivery import Delivery, DeliveryStatus
from app.models.event import Event
from app.schemas.delivery import DeliveryOut, DeliveryPage

router = APIRouter(prefix="/deliveries", tags=["deliveries"])
dlq_router = APIRouter(prefix="/dlq", tags=["deliveries"])


def _encode_cursor(delivery: Delivery) -> str:
    """Opaque keyset-курсор: позиция последнего элемента страницы."""
    raw = f"{delivery.created_at.isoformat()}|{delivery.id}"
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        padding = "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(cursor + padding).decode()
        ts_raw, id_raw = raw.split("|", 1)
        return datetime.fromisoformat(ts_raw), UUID(id_raw)
    except (ValueError, binascii.Error) as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid cursor") from exc


def _owned_delivery_query(tenant_id: UUID) -> Select[Delivery]:
    """Доставки тенанта: скоуп через event (deliveries своего tenant_id не хранит)."""
    return (
        select(Delivery)
        .join(Event, Event.id == Delivery.event_id)
        .where(Event.tenant_id == tenant_id)
    )


async def _delivery_page(
    session: AsyncSession,
    tenant_id: UUID,
    *,
    status_filter: DeliveryStatus | None,
    endpoint_id: UUID | None,
    event_id: UUID | None,
    limit: int,
    cursor: str | None,
) -> DeliveryPage:
    """Общая выборка для /v1/deliveries и /v1/dlq: фильтры + keyset-пагинация.

    Почему keyset, а не OFFSET: при постоянной вставке доставок OFFSET «съезжает»
    и элементы дублируются/пропадают. Курсор фиксирует (created_at, id) последнего
    элемента, поэтому страницы стыкуются без пропусков и дублей.
    """
    stmt = _owned_delivery_query(tenant_id)

    if status_filter is not None:
        stmt = stmt.where(Delivery.status == status_filter)
    if endpoint_id is not None:
        stmt = stmt.where(Delivery.endpoint_id == endpoint_id)
    if event_id is not None:
        stmt = stmt.where(Delivery.event_id == event_id)
    if cursor is not None:
        cursor_ts, cursor_id = _decode_cursor(cursor)
        stmt = stmt.where(
            or_(
                Delivery.created_at < cursor_ts,
                and_(Delivery.created_at == cursor_ts, Delivery.id < cursor_id),
            )
        )

    stmt = stmt.order_by(Delivery.created_at.desc(), Delivery.id.desc()).limit(limit + 1)
    rows = list((await session.scalars(stmt)).all())

    has_more = len(rows) > limit
    page = rows[:limit]
    next_cursor = _encode_cursor(page[-1]) if has_more and page else None

    return DeliveryPage(
        items=[DeliveryOut.model_validate(delivery) for delivery in page],
        next_cursor=next_cursor,
    )


@router.get("", response_model=DeliveryPage)
async def list_deliveries(
    session: SessionDep,
    tenant: TenantDep,
    status_filter: DeliveryStatus | None = Query(default=None, alias="status"),
    endpoint_id: UUID | None = None,
    event_id: UUID | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = None,
) -> DeliveryPage:
    """Список доставок тенанта: новые сверху, фильтры + keyset-пагинация по курсору."""
    return await _delivery_page(
        session,
        tenant.id,
        status_filter=status_filter,
        endpoint_id=endpoint_id,
        event_id=event_id,
        limit=limit,
        cursor=cursor,
    )


@dlq_router.get("", response_model=DeliveryPage)
async def list_dlq(
    session: SessionDep,
    tenant: TenantDep,
    endpoint_id: UUID | None = None,
    event_id: UUID | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = None,
) -> DeliveryPage:
    """DLQ: доставки, исчерпавшие попытки (status=failed). Повтор — POST .../replay."""
    return await _delivery_page(
        session,
        tenant.id,
        status_filter=DeliveryStatus.failed,
        endpoint_id=endpoint_id,
        event_id=event_id,
        limit=limit,
        cursor=cursor,
    )


@router.post(
    "/{delivery_id}/replay",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=DeliveryOut,
)
async def replay_delivery(delivery_id: UUID, session: SessionDep, tenant: TenantDep) -> DeliveryOut:
    """Переиграть доставку: вернуть в очередь с нуля (попытки, backoff, ошибки).

    Разрешено из любого статуса: и для failed (DLQ), и для succeeded (ручная повторная
    отправка). История прошлых попыток остаётся в delivery_attempts.
    """
    delivery = await session.scalar(
        _owned_delivery_query(tenant.id).where(Delivery.id == delivery_id)
    )
    if delivery is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Delivery not found")

    # next_attempt_at — по часам БД (func.now()): с ними же сравнивает claim_batch
    await session.execute(
        update(Delivery)
        .where(Delivery.id == delivery.id)
        .values(
            status=DeliveryStatus.pending,
            attempts=0,
            next_attempt_at=func.now(),
            locked_until=None,
            last_error=None,
            response_status=None,
        )
        .execution_options(synchronize_session=False)
    )
    await session.commit()
    await session.refresh(delivery)
    return DeliveryOut.model_validate(delivery)
