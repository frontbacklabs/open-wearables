"""SQL of the one-off repair of daily totals that no longer match their samples (fork, see rule 51 in AGENTS.md)."""

from collections import defaultdict
from collections.abc import Collection, Iterable
from datetime import date, timedelta
from enum import StrEnum
from itertools import zip_longest
from typing import NamedTuple, cast
from uuid import UUID

from sqlalchemy import CursorResult, select, text

from app.database import DbSession
from app.mappings import SERIES_VALUE_SCALE
from app.models import DataSource
from app.repositories.local_day import OFFSET_REACH, sample_day_sql, utc_midnight
from app.repositories.series_reconcile_repository import NOT_RECONCILED_SOURCE

# Local days one statement reads, with the 14 hours an offset reaches either side. Few, because a busy source's samples
# are scattered over the table, and reading them uncached has to end within the statement timeout.
MAX_DAYS_PER_RANGE = 7

_SAMPLE_DAY = sample_day_sql("s")
_ROW_DAY = "((a.period_start AT TIME ZONE 'UTC') + a.zone_offset::interval)::date"
_COMPUTED_DAY = "a.data_source_id = :source_id AND a.computed_by = 'open_wearables' AND a.period_kind = 'day'"

_ROW_DAYS = text(f"SELECT DISTINCT {_ROW_DAY} AS day FROM series_aggregate a WHERE {_COMPUTED_DAY} ORDER BY day")

# Days with a row built from the old archive, whose samples were deleted on purpose. The whole day counts: recalculating
# it rewrites the rows of every series.
_ARCHIVE_DAYS = text(f"""
    SELECT DISTINCT {_ROW_DAY} AS day FROM series_aggregate a
    JOIN data_point_series_archive o ON o.data_source_id = a.data_source_id AND o.bucket_start_at = a.period_start
        AND o.series_type_definition_id = a.series_type_definition_id
    WHERE {_COMPUTED_DAY} AND a.period_start >= :lo AND a.period_start < :hi AND {_ROW_DAY} = ANY(:days)
""")

# moved: the samples of an emptied row's own period, all of which belong to another local day by now.
_WRONG_ROWS = text(f"""
    WITH stored AS MATERIALIZED (
        SELECT a.id, a.series_type_definition_id AS type_id, {_ROW_DAY} AS day, a.period_start, a.period_end,
            a.count, a.avg
        FROM series_aggregate a
        WHERE {_COMPUTED_DAY} AND a.period_start >= :lo AND a.period_start < :hi AND {_ROW_DAY} = ANY(:days)
    ), actual AS (
        SELECT s.series_type_definition_id AS type_id, {_SAMPLE_DAY} AS day, count(*) AS count, avg(s.value) AS avg
        FROM series_sample s
        WHERE s.data_source_id = :source_id
            AND s.series_type_definition_id = ANY(ARRAY(SELECT DISTINCT type_id FROM stored))
            AND s.recorded_at >= :lo AND s.recorded_at < :hi AND {_SAMPLE_DAY} = ANY(:days)
        GROUP BY 1, 2
    )
    SELECT stored.id, stored.day, CASE
        WHEN actual.count IS NULL THEN CASE WHEN moved.count >= stored.count THEN 'emptied' ELSE 'kept' END
        WHEN stored.count > actual.count OR (stored.count = actual.count AND stored.avg > actual.avg) THEN 'high'
        ELSE 'low' END AS kind
    FROM stored
    LEFT JOIN actual USING (type_id, day)
    LEFT JOIN LATERAL (
        SELECT count(*) AS count FROM series_sample s
        WHERE actual.count IS NULL AND s.data_source_id = :source_id AND s.series_type_definition_id = stored.type_id
            AND s.recorded_at >= stored.period_start AND s.recorded_at < stored.period_end
            AND {_SAMPLE_DAY} <> stored.day
    ) moved ON true
    WHERE actual.count IS NULL OR actual.count <> stored.count
        OR abs(actual.avg - stored.avg) > power(10::numeric, -{SERIES_VALUE_SCALE})
""")

_MOVED_TO = text(f"""
    SELECT a.id, moved.day FROM series_aggregate a
    CROSS JOIN LATERAL (
        SELECT DISTINCT {_SAMPLE_DAY} AS day FROM series_sample s
        WHERE s.data_source_id = a.data_source_id AND s.series_type_definition_id = a.series_type_definition_id
            AND s.recorded_at >= a.period_start AND s.recorded_at < a.period_end
    ) moved
    WHERE a.id = ANY(:ids)
""")

# In the order AggregateRepository upserts them, so the two can't deadlock. The copy stays text on its way through
# Python: no value is ever a float.
_DAY_ROWS = f"""
    SELECT a.id, a.series_type_definition_id AS type_id, {_ROW_DAY} AS day, to_jsonb(a)::text AS copy
    FROM series_aggregate a
    WHERE {_COMPUTED_DAY} AND a.period_start >= :lo AND a.period_start < :hi AND {_ROW_DAY} = ANY(:days)
    ORDER BY a.series_type_definition_id::text COLLATE "C", day, a.zone_offset COLLATE "C"
"""
_READ_DAY_ROWS = text(_DAY_ROWS)
_LOCK_DAY_ROWS = text(f"{_DAY_ROWS} FOR UPDATE")

_DELETE_ROWS = text("DELETE FROM series_aggregate WHERE id = ANY(:ids)")

_SAVE_COPY = text("""
    INSERT INTO series_aggregate_repair (id, data_source_id, series_type_definition_id, local_day, before, after)
    VALUES (gen_random_uuid(), :source_id, :type_id, :day, CAST(:before AS jsonb), CAST(:after AS jsonb))
""")

_DELETE_OLD_COPIES = text("""
    DELETE FROM series_aggregate_repair WHERE id = ANY(ARRAY(
        SELECT id FROM series_aggregate_repair WHERE created_at < now() - CAST(:age AS interval) LIMIT :limit
    ))
""")

_SOURCES_TO_RESTORE = text(
    "SELECT DISTINCT data_source_id FROM series_aggregate_repair WHERE restored_at IS NULL ORDER BY data_source_id"
)
# Latest repair first. Within one, added rows go first: they can hold the key of a row deleted from the day beside.
_COPIES_TO_RESTORE = text("""
    SELECT id, local_day FROM series_aggregate_repair
    WHERE data_source_id = :source_id AND restored_at IS NULL
    ORDER BY created_at DESC, before IS NULL DESC, after IS NULL, id
""")

# Compared as rows, not as JSON: timestamps are written in the session's time zone.
_IS_AFTER = "a IS NOT DISTINCT FROM jsonb_populate_record(NULL::series_aggregate, r.after)"
_CAN_RESTORE = text(f"""
    SELECT CASE
        WHEN r.after IS NULL THEN samples.count = 0 AND NOT EXISTS (
            SELECT 1 FROM series_aggregate a
            WHERE a.data_source_id = r.data_source_id AND a.series_type_definition_id = r.series_type_definition_id
                AND a.computed_by = 'open_wearables' AND a.period_kind = 'day' AND {_ROW_DAY} = r.local_day
        )
        ELSE samples.count = (r.after->>'count')::bigint AND EXISTS (
            SELECT 1 FROM series_aggregate a WHERE a.id = (r.after->>'id')::uuid AND {_IS_AFTER}
        ) END
        AND NOT EXISTS (
            SELECT 1 FROM series_aggregate a, jsonb_populate_record(NULL::series_aggregate, r.before) b
            WHERE a.data_source_id = b.data_source_id AND a.series_type_definition_id = b.series_type_definition_id
                AND a.period_kind = b.period_kind AND a.period_start = b.period_start
                AND a.computed_by = b.computed_by AND a.id IS DISTINCT FROM (r.after->>'id')::uuid
        )
    FROM series_aggregate_repair r
    CROSS JOIN LATERAL (
        SELECT count(*) AS count FROM series_sample s
        WHERE s.data_source_id = r.data_source_id AND s.series_type_definition_id = r.series_type_definition_id
            AND s.recorded_at >= (r.local_day::timestamp AT TIME ZONE 'UTC') - CAST(:reach AS interval)
            AND s.recorded_at < ((r.local_day + 1)::timestamp AT TIME ZONE 'UTC') + CAST(:reach AS interval)
            AND {_SAMPLE_DAY} = r.local_day
    ) samples
    WHERE r.id = :id AND r.restored_at IS NULL
""")
_LOCK_AFTER = text("""
    SELECT 1 FROM series_aggregate a
    WHERE a.id = (SELECT (r.after->>'id')::uuid FROM series_aggregate_repair r WHERE r.id = :id)
    FOR UPDATE
""")
_REMOVE_AFTER = text(f"""
    DELETE FROM series_aggregate a USING series_aggregate_repair r
    WHERE r.id = :id AND r.after IS NOT NULL AND a.id = (r.after->>'id')::uuid AND {_IS_AFTER}
""")
_PUT_BACK_BEFORE = text("""
    INSERT INTO series_aggregate
    SELECT b.* FROM series_aggregate_repair r, jsonb_populate_record(NULL::series_aggregate, r.before) b
    WHERE r.id = :id AND r.before IS NOT NULL
""")
_MARK_RESTORED = text("UPDATE series_aggregate_repair SET restored_at = now() WHERE id = :id")


class Kind(StrEnum):
    """How a day row differs from its samples; BLOCKED counts days instead."""

    HIGH = "high"
    LOW = "low"
    # No sample is left on the day: they moved to another one.
    EMPTIED = "emptied"
    # No sample is left on the day, and not all are on days the repair can put right: the row stays.
    KEPT = "kept"
    # A wrong day left as it was: correcting it would replace the row of another day.
    BLOCKED = "blocked"


class FoundRow(NamedTuple):
    id: UUID
    day: date
    kind: Kind
    # Of an emptied row: the days that hold its samples now.
    moved_to: frozenset[date] = frozenset()


class DayRow(NamedTuple):
    id: UUID
    type_id: int
    day: date
    copy: str


class SeriesAggregateRepairRepository:
    def sources(self, db: DbSession, after: UUID | None, limit: int) -> list[UUID]:
        """Data sources with an owner in id order after ``after``, without those of merged values."""
        query = select(DataSource.id).where(DataSource.user_id.is_not(None), NOT_RECONCILED_SOURCE)
        if after is not None:
            query = query.where(DataSource.id > after)
        return list(db.scalars(query.order_by(DataSource.id).limit(limit)))

    def owner(self, db: DbSession, source_id: UUID) -> str | None:
        return db.scalar(select(DataSource.user_id).where(DataSource.id == source_id))

    def row_days(self, db: DbSession, source_id: UUID) -> list[date]:
        """The local days the source has computed day rows for, in order."""
        return list(db.scalars(_ROW_DAYS, {"source_id": source_id}))

    def wrong_rows(self, db: DbSession, source_id: UUID, days: list[date]) -> list[FoundRow]:
        """The computed rows of these days, at most MAX_DAYS_PER_RANGE from first to last, that don't match the
        samples stored now."""
        rows = db.execute(_WRONG_ROWS, _range(source_id, days))
        return [FoundRow(row.id, row.day, Kind(row.kind)) for row in rows]

    def archive_days(self, db: DbSession, source_id: UUID, days: list[date]) -> set[date]:
        """Those of these days with a row built from the old archive."""
        return set(db.scalars(_ARCHIVE_DAYS, _range(source_id, days)))

    def moved_to(self, db: DbSession, ids: Collection[UUID]) -> dict[UUID, frozenset[date]]:
        """The local days that now hold the samples of these emptied rows."""
        found: dict[UUID, set[date]] = defaultdict(set)
        for row in db.execute(_MOVED_TO, {"ids": list(ids)}) if ids else ():
            found[row.id].add(row.day)
        return {id_: frozenset(days) for id_, days in found.items()}

    def day_rows(self, db: DbSession, source_id: UUID, days: Iterable[date], lock: bool = False) -> list[DayRow]:
        """Whole copies of the computed rows of these days and the days beside them. A row's key is its start, which two
        neighbouring days share when their offsets are a day apart, so writing one day can replace the other's row."""
        around = sorted({day + timedelta(days=step) for day in days for step in (-1, 0, 1)})
        rows = db.execute(_LOCK_DAY_ROWS if lock else _READ_DAY_ROWS, _range(source_id, around))
        return [DayRow(row.id, row.type_id, row.day, row.copy) for row in rows]

    def delete_rows(self, db: DbSession, ids: Collection[UUID]) -> None:
        if ids:
            db.execute(_DELETE_ROWS, {"ids": list(ids)})

    def save_changes(self, db: DbSession, source_id: UUID, before: list[DayRow], after: list[DayRow]) -> set[date]:
        """Save one copy per row that differs between the two states; returns the days that changed."""
        same = {row.copy for row in before} & {row.copy for row in after}
        changes: dict[tuple[int, date], tuple[list[str], list[str]]] = defaultdict(lambda: ([], []))
        for side, rows in enumerate((before, after)):
            for row in rows:
                if row.copy not in same:
                    changes[(row.type_id, row.day)][side].append(row.copy)
        copies = [
            {"source_id": source_id, "type_id": type_id, "day": day, "before": old, "after": new}
            for (type_id, day), (olds, news) in changes.items()
            for old, new in zip_longest(olds, news)
        ]
        if copies:
            db.execute(_SAVE_COPY, copies)
        return {day for _, day in changes}

    def delete_old_copies(self, db: DbSession, age: timedelta, limit: int) -> int:
        return cast(CursorResult, db.execute(_DELETE_OLD_COPIES, {"age": age, "limit": limit})).rowcount

    def sources_to_restore(self, db: DbSession) -> list[UUID]:
        return list(db.scalars(_SOURCES_TO_RESTORE))

    def copies_to_restore(self, db: DbSession, source_id: UUID) -> list[tuple[UUID, date]]:
        """(id, local day) of the source's copies not put back yet, in the order to do it."""
        return [(row.id, row.local_day) for row in db.execute(_COPIES_TO_RESTORE, {"source_id": source_id})]

    def can_restore(self, db: DbSession, copy_id: UUID) -> bool:
        """Whether nothing has changed the day since the repair."""
        return bool(db.scalar(_CAN_RESTORE, {"id": copy_id, "reach": OFFSET_REACH}))

    def restore(self, db: DbSession, copy_id: UUID) -> bool:
        """Undo one change, unless something has changed the day since."""
        db.execute(_LOCK_AFTER, {"id": copy_id})
        if not self.can_restore(db, copy_id):
            return False
        db.execute(_REMOVE_AFTER, {"id": copy_id})
        db.execute(_PUT_BACK_BEFORE, {"id": copy_id})
        db.execute(_MARK_RESTORED, {"id": copy_id})
        return True


def _range(source_id: UUID, days: list[date]) -> dict:
    lo = utc_midnight(days[0]) - OFFSET_REACH
    hi = utc_midnight(days[-1]) + timedelta(days=1) + OFFSET_REACH
    return {"source_id": source_id, "days": days, "lo": lo, "hi": hi}
