from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field


class InsightSession(BaseModel):
    session_id: str | int
    start: datetime
    end: datetime
    is_nap: bool | None = None
    epoch_seconds: int | None = Field(None, gt=0, le=3600)
    efficiency: Decimal | None = None
