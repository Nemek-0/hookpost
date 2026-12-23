from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from app.schemas.delivery import DeliveryOut


class EventIn(BaseModel):
    type: str = Field(min_length=1, max_length=255, examples=["invoice.paid"])
    payload: dict[str, Any] = Field(examples=[{"invoice_id": "inv_123", "amount": 1000}])


class EventAccepted(BaseModel):
    id: UUID
    type: str
    created_at: datetime
    delivery_count: int


class EventDetail(BaseModel):
    id: UUID
    type: str
    created_at: datetime
    deliveries: list[DeliveryOut]
