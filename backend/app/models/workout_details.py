from typing import ClassVar

from sqlalchemy.orm import Mapped

from app.mappings import FKEventRecord, json_binary, numeric_5_2, numeric_10_3, str_10, str_32, str_255
from app.schemas.enums import EventCategory

from .event_record_detail import DetailType, EventRecordDetail


class WorkoutDetails(EventRecordDetail):
    """Per-workout aggregates and metrics."""

    __tablename__ = "workout_details"

    detail_type: ClassVar[DetailType] = EventCategory.WORKOUT

    record_id: Mapped[FKEventRecord]

    heart_rate_min: Mapped[int | None]
    heart_rate_max: Mapped[int | None]
    heart_rate_avg: Mapped[numeric_5_2 | None]
    energy_burned: Mapped[numeric_10_3 | None]
    distance: Mapped[numeric_10_3 | None]
    steps_count: Mapped[int | None]

    max_speed: Mapped[numeric_5_2 | None]
    max_watts: Mapped[numeric_10_3 | None]
    moving_time_seconds: Mapped[int | None]
    total_elevation_gain: Mapped[numeric_10_3 | None]
    average_speed: Mapped[numeric_5_2 | None]
    average_cadence: Mapped[numeric_5_2 | None]
    average_watts: Mapped[numeric_10_3 | None]
    elev_high: Mapped[numeric_10_3 | None]
    elev_low: Mapped[numeric_10_3 | None]

    segments: Mapped[json_binary | None]
    hr_zones: Mapped[json_binary | None]
    power_zones: Mapped[json_binary | None]

    entry_source: Mapped[str_32 | None]
    intensity: Mapped[str_10 | None]
    label: Mapped[str_255 | None]
