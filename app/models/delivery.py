import enum
from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    DateTime,
    ForeignKey,
    Index,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy import Enum as SAEnum
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin


class DeliveryStatus(enum.StrEnum):
    pending = "pending"
    delivering = "delivering"
    retrying = "retrying"
    succeeded = "succeeded"
    failed = "failed"  # dead-letter: попытки исчерпаны


class Delivery(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """Очередь доставок: Postgres как очередь, воркер берёт строки через SKIP LOCKED."""

    __tablename__ = "deliveries"
    __table_args__ = (
        UniqueConstraint("event_id", "endpoint_id", name="uq_deliveries_event_endpoint"),
        # Keyset-пагинация /v1/deliveries и /v1/dlq: ORDER BY created_at DESC, id DESC
        Index("ix_deliveries_created_at_id", "created_at", "id"),
        # Частичный индекс под выборку «что пора доставить»
        Index(
            "ix_deliveries_due",
            "next_attempt_at",
            postgresql_where=text("status IN ('pending', 'retrying')"),
        ),
    )

    event_id: Mapped[UUID] = mapped_column(
        ForeignKey("events.id", ondelete="CASCADE"), index=True, nullable=False
    )
    endpoint_id: Mapped[UUID] = mapped_column(
        ForeignKey("endpoints.id", ondelete="CASCADE"), index=True, nullable=False
    )
    status: Mapped[DeliveryStatus] = mapped_column(
        SAEnum(DeliveryStatus, name="delivery_status"),
        default=DeliveryStatus.pending,
        server_default=DeliveryStatus.pending.value,
    )
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)
    response_status: Mapped[int | None]


class DeliveryAttempt(UUIDPrimaryKeyMixin, Base):
    """История попыток — для дашборда и отладки."""

    __tablename__ = "delivery_attempts"
    __table_args__ = (
        # Retention-чистка воркером: DELETE ... WHERE created_at < cutoff без seq scan
        Index("ix_delivery_attempts_created_at", "created_at"),
    )

    delivery_id: Mapped[UUID] = mapped_column(
        ForeignKey("deliveries.id", ondelete="CASCADE"), index=True, nullable=False
    )
    attempt_no: Mapped[int] = mapped_column(nullable=False)
    status_code: Mapped[int | None]
    error: Mapped[str | None] = mapped_column(Text)
    duration_ms: Mapped[int | None]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
