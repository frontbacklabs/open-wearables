"""Documented Throne Personal API response shapes (personal/v1 OpenAPI)."""

from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Profile(BaseModel):
    """GET /me. Only ``id`` may be persisted; names are intentionally not modelled."""

    id: str


class SessionType(str, Enum):
    THRONE_DEVICE = "THRONE_DEVICE"
    APP_IMAGE = "APP_IMAGE"
    MANUAL = "MANUAL"


class Scores(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    gut_health_score: float | None = Field(None, alias="gutHealthScore")
    hydration_score: float | None = Field(None, alias="hydrationScore")
    bathroom_habits_score: int | None = Field(None, alias="bathroomHabitsScore")
    bristol_stool_scale: int | None = Field(None, alias="bristolStoolScale")


class SessionSummary(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: str
    user_id: str = Field(alias="userId")
    created: datetime
    updated: datetime
    start_time: datetime = Field(alias="startTime")
    end_time: datetime | None = Field(None, alias="endTime")
    type: SessionType
    has_stool: bool = Field(alias="hasStool")
    has_urination: bool = Field(alias="hasUrination")
    scores: Scores

    @field_validator("created", "updated", "start_time", "end_time", mode="after")
    @classmethod
    def _utc(cls, value: datetime | None) -> datetime | None:
        # Throne documents UTC RFC3339 values, commonly without an offset suffix.
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value


class SessionList(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    sessions: list[SessionSummary]
    next_page_token: str | None = Field(None, alias="nextPageToken")


class ErrorBody(BaseModel):
    code: str | None = None
    message: str | None = None


class ErrorEnvelope(BaseModel):
    """Throne error envelope shape; bodies are never logged or exposed."""

    error: ErrorBody
