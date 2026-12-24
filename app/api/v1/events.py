from typing import Annotated
from uuid import UUID

import structlog
from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from sqlalchemy import any_, func, literal, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.api.deps import SessionDep, TenantDep, enforce_event_rate_limit
from app.models.delivery import Delivery, DeliveryStatus
from app.models.endpoint import Endpoint
from app.models.event import Event
from app.schemas.delivery import DeliveryOut
from app.schemas.event import EventAccepted, EventDetail, EventIn

router = APIRouter(prefix="/events", tags=["events"])
log = structlog.get_logger(__name__)


async def _matching_endpoints(
    session: SessionDep, tenant_id: UUID, event_type: str
) -> list[Endpoint]:
    stmt = select(Endpoint).where(
        Endpoint.tenant_id == tenant_id,
        Endpoint.is_active.is_(True),
        or_(
            func.cardinality(Endpoint.event_types) == 0,
            literal(event_type) == any_(Endpoint.event_types),
        ),
    )
    return list((await session.scalars(stmt)).all())


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=EventAccepted,
    dependencies=[Depends(enforce_event_rate_limit)],
)
async def create_event(
    payload: EventIn,
    session: SessionDep,
    tenant: TenantDep,
    response: Response,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=255)] = None,
) -> EventAccepted:
    """Принять событие и в ОДНОЙ транзакции создать доставки.

    - 202: событие новое, доставки (если есть подходящие endpoints) поставлены в очередь;
    - 200: повтор с тем же Idempotency-Key — возвращаем существующее событие.
    """
    endpoints = await _matching_endpoints(session, tenant.id, payload.type)

    insert_stmt = (
        pg_insert(Event)
        .values(
            tenant_id=tenant.id,
            type=payload.type,
            payload=payload.payload,
            idempotency_key=idempotency_key,
        )
        .on_conflict_do_nothing(constraint="uq_events_tenant_idempotency_key")
        .returning(Event.id, Event.type, Event.created_at)
    )
    inserted = (await session.execute(insert_stmt)).first()

    if inserted is None:
        # Конфликт идемпотентности (возможен только при заданном Idempotency-Key)
        existing = await session.scalar(
            select(Event).where(
                Event.tenant_id == tenant.id,
                Event.idempotency_key == idempotency_key,
            )
        )
        if existing is None:  # pragma: no cover - защита от неконсистентности
            raise HTTPException(status.HTTP_409_CONFLICT, "Idempotency conflict")

        delivery_count = await session.scalar(
            select(func.count()).select_from(Delivery).where(Delivery.event_id == existing.id)
        )
        response.status_code = status.HTTP_200_OK
        log.info("event.idempotent_replay", event_id=str(existing.id), tenant_id=str(tenant.id))
        return EventAccepted(
            id=existing.id,
            type=existing.type,
            created_at=existing.created_at,
            delivery_count=delivery_count or 0,
        )

    if endpoints:
        session.add_all(
            [
                Delivery(
                    event_id=inserted.id,
                    endpoint_id=endpoint.id,
                    status=DeliveryStatus.pending,
                )
                for endpoint in endpoints
            ]
        )
    await session.commit()

    log.info(
        "event.accepted",
        event_id=str(inserted.id),
        event_type=inserted.type,
        tenant_id=str(tenant.id),
        deliveries=len(endpoints),
    )
    return EventAccepted(
        id=inserted.id,
        type=inserted.type,
        created_at=inserted.created_at,
        delivery_count=len(endpoints),
    )


@router.get("/{event_id}", response_model=EventDetail)
async def get_event(event_id: UUID, session: SessionDep, tenant: TenantDep) -> EventDetail:
    event = await session.scalar(
        select(Event).where(Event.id == event_id, Event.tenant_id == tenant.id)
    )
    if event is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Event not found")

    deliveries = list(
        (
            await session.scalars(
                select(Delivery).where(Delivery.event_id == event.id).order_by(Delivery.created_at)
            )
        ).all()
    )
    return EventDetail(
        id=event.id,
        type=event.type,
        created_at=event.created_at,
        deliveries=[DeliveryOut.model_validate(delivery) for delivery in deliveries],
    )
