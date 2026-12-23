from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl


class EndpointIn(BaseModel):
    url: HttpUrl
    description: str | None = Field(default=None, max_length=255)
    event_types: list[str] = Field(default_factory=list)


class EndpointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    url: str
    description: str | None
    event_types: list[str]
    is_active: bool
    created_at: datetime


class EndpointCreated(EndpointOut):
    """Ответ при создании: секрет подписи показывается один раз."""

    secret: str


class SecretOut(BaseModel):
    secret: str
