from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class EventIn(BaseModel):
    type: str = Field(min_length=1, max_length=255, examples=["invoice.paid"])
    payload: dict[str, Any] = Field(examples=[{"invoice_id": "inv_123", "amount": 1000}])


class EventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type: str
    created_at: datetime
