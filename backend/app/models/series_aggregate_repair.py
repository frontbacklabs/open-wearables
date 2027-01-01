from datetime import date, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import PrimaryKey


class SeriesAggregateRepair(BaseDbModel):
    """A copy of one daily total the one-off repair changed, to put it back by hand (fork).

    before and after are whole series_aggregate rows: both set = recalculated, before only = deleted, after only =
    inserted. They hold health values: no route, schema, admin page or log line may show them.
    """

    __tablename__ = "series_aggregate_repair"
    __table_args__ = (
        CheckConstraint("before IS NOT NULL OR after IS NOT NULL", name="ck_series_aggregate_repair_has_copy"),
    )

    id: Mapped[PrimaryKey[UUID]]
    restored_at: Mapped[datetime | None]
    data_source_id: Mapped[UUID] = mapped_column(ForeignKey("data_source.id", ondelete="CASCADE"), index=True)
    series_type_definition_id: Mapped[int]
    local_day: Mapped[date]
    before: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    after: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))

    def __repr__(self) -> str:
        """Without the copies, which the inherited one would print."""
        return f"<SeriesAggregateRepair(id={self.id})>"
