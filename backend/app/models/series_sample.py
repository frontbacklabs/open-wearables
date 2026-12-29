from datetime import datetime

from sqlalchemy import Index, UniqueConstraint, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import (
    FKDataSource,
    FKSeriesTypeDefinition,
    numeric_unbounded,
    smallint,
    str_10,
)


class SeriesSample(BaseDbModel):
    """Unified time-series data points for device metrics (heart rate, steps, energy, etc.)."""

    __tablename__ = "series_sample"
    __table_args__ = (
        UniqueConstraint(
            "data_source_id",
            "series_type_definition_id",
            "recorded_at",
            name="uq_series_sample_source_type_time",
        ),
        Index(
            "ix_series_sample_heart_rate_covering",
            "data_source_id",
            "recorded_at",
            postgresql_include=["value", "zone_offset"],
            postgresql_where=text("series_type_definition_id = 1"),
        ),
    )
    # No primary key in the table: the unique key identifies a row, the ORM maps it as one.
    __mapper_args__ = {"primary_key": ("data_source_id", "series_type_definition_id", "recorded_at")}

    data_source_id: Mapped[FKDataSource]
    recorded_at: Mapped[datetime]
    zone_offset: Mapped[str_10 | None]
    window_seconds: Mapped[int | None]
    value: Mapped[numeric_unbounded]
    series_type_definition_id: Mapped[FKSeriesTypeDefinition]
    user_short_id: Mapped[int | None]
    source_short_id: Mapped[smallint | None]
    type_short_id: Mapped[smallint | None]
    created_at = None  # ty: ignore[invalid-assignment]
