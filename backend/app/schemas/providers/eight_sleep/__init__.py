from datetime import datetime
from decimal import Decimal

from pydantic import AliasChoices, BaseModel, Field


class SleepSession(BaseModel):
    session_id: str | int = Field(validation_alias=AliasChoices("session_id", "id"))
    start: datetime = Field(validation_alias=AliasChoices("start", "start_time"))
    end: datetime = Field(validation_alias=AliasChoices("end", "end_time"))
    is_nap: bool | None = None
    efficiency: Decimal | None = None
    sleep_duration_seconds: int | None = None
    stage_durations: dict[str, int | None] | None = None


class Interval(BaseModel):
    stage: str
    start: datetime
    end: datetime
