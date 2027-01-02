"""Read-only session rollup for proposed intervals, including records without a database ID yet."""

import hashlib
from datetime import UTC, date
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.integrations import rollup_queue
from app.models import EventRecord, EventRecordAggregate
from app.repositories.aggregate_repository import AggregateRepository
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.local_day import OFFSET_REACH, every_series_type_sql
from app.repositories.series_rollup_repository import _STATS, _archived_session_metrics, _stats
from app.schemas.enums import ComputedBy, get_series_type_id
from app.schemas.enums.aggregation_method import get_aggregation_method
from app.services.providers.oura.coverage import SLEEP_SCALAR_SERIES
from app.services.providers.oura.sleep_nights import SleepSession, night_vitals
from scripts.oura_sleep_repair import Item, require
from scripts.oura_sleep_repair.source import Scope, Window

# Use the session rollup's inclusive range and statistics. The ordinary rollup
# selects every overlapping record, including neighbors outside the approval.
_RANGE = f"""
    FROM series_sample s
    WHERE s.data_source_id = :source AND s.recorded_at BETWEEN :start AND :end
        AND {every_series_type_sql("s")}
"""
_PROPOSED = text(f"SELECT s.series_type_definition_id, {_STATS} {_RANGE} GROUP BY 1 ORDER BY 1")
_PROVIDER_TYPES = {get_series_type_id(series) for series in SLEEP_SCALAR_SERIES.values()}


def sample_guard(db: Session, scope: Scope, lock: bool) -> str:
    """Protect old and new intervals, including gaps exposed by a split, without exporting sample values."""
    cutoff = max(
        ArchivalSettingRepository().deleted_before(db) or date.min,
        rollup_queue.source_deleted_before(scope.source_id) or date.min,
    )
    # Samples can have different local offsets from the event. Refuse even
    # partial intersections with a day retention may already have removed.
    versions = hashlib.sha256()
    query = text(
        "SELECT s.tableoid::text, s.xmin::text, s.ctid::text, "
        f"encode(sha256(convert_to(s::text, 'UTF8')), 'hex') {_RANGE} "
        "ORDER BY s.series_type_definition_id, s.recorded_at" + (" FOR SHARE NOWAIT" if lock else "")
    )
    for start, end in scope.windows:
        require((start.astimezone(UTC) - OFFSET_REACH).date() >= cutoff, "aggregate_coverage")
        # account() holds the source FOR UPDATE against new FK references.
        # Existing samples also need row locks against corrections and deletes.
        versions.update(b"|")
        for row in db.execute(query, {"source": scope.source_id, "start": start, "end": end}):
            versions.update((":".join(row) + ";").encode())
    return versions.hexdigest()


def _statistics(db: Session, source: UUID, span: Window) -> list[Item]:
    params = {"source": source, "start": span[0], "end": span[1]}
    return [
        {
            "series_type_definition_id": row.series_type_definition_id,
            "computed_by": ComputedBy.OPEN_WEARABLES,
            **_stats(row),
        }
        for row in db.execute(_PROPOSED, params)
    ]


def check_coverage(
    db: Session, source: UUID, stored: list[EventRecord], aggregates: list[EventRecordAggregate]
) -> None:
    """Missing samples on an old interval cannot be explained by a proposed boundary change."""
    records = {row.id: row for row in stored}
    require(not _archived_session_metrics(db, [source], list(records)), "aggregate_coverage")
    available: dict[UUID, dict[int, int]] = {}
    for row in aggregates:
        if row.record_id not in records:
            continue
        if row.computed_by == ComputedBy.PROVIDER:
            require(row.series_type_definition_id in _PROVIDER_TYPES, "aggregate_coverage")
            continue
        if row.record_id not in available:
            event = records[row.record_id]
            stats = _statistics(db, source, (event.start_datetime, event.end_datetime))
            available[row.record_id] = {stat["series_type_definition_id"]: stat["count"] for stat in stats}
        require(available[row.record_id].get(row.series_type_definition_id, 0) >= row.count > 0, "aggregate_coverage")


def desired(
    db: Session, source: UUID, span: Window, group: list[SleepSession], by_id: dict[UUID, Item]
) -> dict[tuple[int, ComputedBy], Item]:
    rows = _statistics(db, source, span)
    vitals = night_vitals([(by_id[record.id], record, detail) for record, detail in group])
    for key, series in SLEEP_SCALAR_SERIES.items():
        value = vitals[key]
        if value is not None:
            require(value.is_finite(), "aggregate_coverage")
            rows.append(
                {
                    "series_type_definition_id": get_series_type_id(series),
                    "computed_by": ComputedBy.PROVIDER,
                    get_aggregation_method(series).value: value,
                    "count": 1,
                }
            )
    # Use the same rounding, null columns and complete replacement semantics
    # as AggregateRepository.replace. IDs are assigned only on apply.
    repo = AggregateRepository(EventRecordAggregate)
    complete = repo._one_per_key([row | {"record_id": None} for row in rows], accumulate=False)
    return {
        (row["series_type_definition_id"], row["computed_by"]): {column: row[column] for column in repo.refreshed}
        for row in complete.values()
    }
