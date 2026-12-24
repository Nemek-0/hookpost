from datetime import datetime

from pydantic import BaseModel


class StatsOut(BaseModel):
    since: datetime
    until: datetime
    events: int
    deliveries: int
    succeeded: int
    failed: int
    in_flight: int
    success_rate: float | None
    attempts: int
    p95_attempt_ms: float | None
