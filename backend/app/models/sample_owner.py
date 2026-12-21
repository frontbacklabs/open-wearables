from datetime import datetime
from uuid import UUID

from sqlalchemy import ForeignKeyConstraint, Index
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel


class SampleOwner(BaseDbModel):
    """Fork session attribution. The sample's unique key is its only stable identity."""

    __tablename__ = "sample_owner"
    __table_args__ = (
        ForeignKeyConstraint(
            ["data_source_id", "series_type_definition_id", "recorded_at"],
            ["series_sample.data_source_id", "series_sample.series_type_definition_id", "series_sample.recorded_at"],
            ondelete="CASCADE",
            onupdate="CASCADE",
        ),
        Index("ix_sample_owner_owner_source", "owner_id", "data_source_id"),
    )

    data_source_id: Mapped[UUID] = mapped_column(primary_key=True)
    series_type_definition_id: Mapped[int] = mapped_column(primary_key=True)
    recorded_at: Mapped[datetime] = mapped_column(primary_key=True)
    owner_id: Mapped[str]
    created_at = None  # ty: ignore[invalid-assignment]
