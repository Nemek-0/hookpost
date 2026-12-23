from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.models.delivery import DeliveryStatus


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_id: UUID
    endpoint_id: UUID
    status: DeliveryStatus
    attempts: int
    next_attempt_at: datetime
    response_status: int | None
    last_error: str | None


class DeliveryPage(BaseModel):
    items: list[DeliveryOut]
    next_cursor: str | None = None
