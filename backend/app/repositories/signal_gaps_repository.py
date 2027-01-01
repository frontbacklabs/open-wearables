"""Bound raw reads by source and time. All elapsed-time calculations use timestamptz."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from heapq import merge
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import text

from app.database import DbSession
from app.integrations import rollup_queue
from app.models import DataSource
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.local_day import OFFSET_REACH, every_series_type_sql, utc_midnight
from app.repositories.series_reconcile_repository import NOT_RECONCILED_SOURCE
from app.schemas.enums import SeriesType, get_series_type_id

HR = get_series_type_id(SeriesType.heart_rate)
MET = get_series_type_id(SeriesType.physical_effort)


class Gap(NamedTuple):
    start: datetime
    end: datetime | None
    last_hr: datetime | None
    last_met: datetime | None


def sources_for_user(db: DbSession, user_id: str) -> list[DataSource]:
    return db.query(DataSource).filter(DataSource.user_id == user_id, NOT_RECONCILED_SOURCE).all()


def retention_cutoffs(db: DbSession, sources: list[DataSource]) -> dict[UUID, date]:
    # Retention advances the global mark before clearing the per-source marks.
    marks = {s.id: rollup_queue.source_deleted_before(s.id) for s in sources}
    cutoff = ArchivalSettingRepository().deleted_before(db) or date.min
    return {key: max(cutoff, mark or date.min) for key, mark in marks.items()}


# Keep changes and the first observation on each local day (Apple needs same-day evidence).
_OFFSET_SAMPLES = f"""
        SELECT recorded_at, zone_offset::interval AS delta,
               ((recorded_at AT TIME ZONE 'UTC') + zone_offset::interval)::date AS day
        FROM series_sample
        WHERE data_source_id = :source AND {every_series_type_sql()}
          AND recorded_at >= :lo AND recorded_at < :hi AND recorded_at <= :now
          AND zone_offset IS NOT NULL
"""
_OFFSET_STREAM = text(f"SELECT recorded_at, delta FROM ({_OFFSET_SAMPLES}) AS samples ORDER BY recorded_at, delta")
_OFFSETS = text(f"""
    WITH readings AS ({_OFFSET_SAMPLES}), changes AS (
        SELECT *, lag(delta) OVER w AS previous, lag(day) OVER w AS previous_day
        FROM readings WINDOW w AS (ORDER BY recorded_at, delta)
    )
    SELECT recorded_at, delta FROM changes
    WHERE delta IS DISTINCT FROM previous OR day IS DISTINCT FROM previous_day
    ORDER BY recorded_at, delta
""")


def offset_readings(
    db: DbSession, source: UUID, start: date, end: date, now: datetime, *, changes_only: bool = True
) -> Iterator[tuple[datetime, timedelta]]:
    lo = utc_midnight(start) - OFFSET_REACH
    stop = utc_midnight(end + timedelta(days=1)) + OFFSET_REACH
    query = _OFFSETS if changes_only else _OFFSET_STREAM.execution_options(yield_per=2048)
    while lo < stop and lo <= now:
        hi = min(stop, lo + timedelta(days=5))
        for at, delta in db.execute(query, {"source": source, "lo": lo, "hi": hi, "now": now}):
            yield at.astimezone(UTC), delta
        lo = hi


def shared_offsets(
    db: DbSession, observations: dict[UUID, list[tuple[datetime, timedelta]]], start: date, end: date, now: datetime
) -> list[tuple[datetime, timedelta]]:
    sources = [key for key, group in observations.items() if group]
    changes = [reading for group in observations.values() for reading in group]
    if len(sources) < 2 or len({delta for _, delta in changes}) < 2:
        return changes

    # Repeating an offset can override a different source's intervening observation.
    # Stream these conflicting histories in time order before dropping repetitions.
    streams = [offset_readings(db, key, start, end, now, changes_only=False) for key in sources]
    result = []
    previous = None
    for at, delta in merge(*streams):
        current = (delta, (at + delta).date())
        if current != previous:
            result.append((at, delta))
            previous = current
    return result


def _probe(series: int, comparison: str, bound: str, order: str = "DESC") -> str:
    """Literal type ids let generic plans use the partial HR index. Only SQL constants go here."""
    return f"""(SELECT recorded_at FROM series_sample
                WHERE data_source_id = :source AND series_type_definition_id = {series}
                  AND recorded_at {comparison} {bound} AND recorded_at <= :now
                ORDER BY recorded_at {order} LIMIT 1)"""


def _signal_edges(series: int) -> str:
    return f"""({series}, {_probe(series, "<", ":lo")}, {_probe(series, ">=", ":lo", "ASC")},
                {_probe(series, ">=", ":hi", "ASC")}, {_probe(series, "<=", ":now")})"""


# Include ties on either side of the requested range, but do not label the whole
# report with a series that stopped before the adjacent reading.
_EXTREMES = text(f"""
    WITH edges(kind, prior, first_in_range, following, latest) AS (
        VALUES {_signal_edges(HR)}, {_signal_edges(MET)}
    )
    SELECT min(coalesce(prior, first_in_range)), max(latest),
           array_agg(kind ORDER BY kind) FILTER (
               WHERE first_in_range < :hi OR prior = (SELECT max(prior) FROM edges)
                  OR following = (SELECT min(following) FROM edges)
           )
    FROM edges
""")


def signal_bounds(
    db: DbSession, source: UUID, lo: datetime, hi: datetime, now: datetime
) -> tuple[datetime | None, datetime | None, list[int]]:
    first, latest, signals = db.execute(_EXTREMES, {"source": source, "lo": lo, "hi": hi, "now": now}).one()
    return first, latest, signals or []


_PRIOR = text(f"""
    SELECT midnight, greatest({_probe(HR, "<", "midnight")}, {_probe(MET, "<", "midnight")})
    FROM unnest(CAST(:midnights AS timestamptz[])) AS midnight
""")


def readings_before_days(
    db: DbSession, source: UUID, midnights: list[datetime], now: datetime
) -> dict[datetime, datetime | None]:
    rows = db.execute(_PRIOR, {"source": source, "now": now, "midnights": midnights})
    return {midnight: prior for midnight, prior in rows}


_COVERAGE_END = "recorded_at + least(coalesce(window_seconds, 0), 3600) * interval '1 second'"


# Reconstruct the carry at each slice from the hour ending at the last prior reading.
# Older windows cannot reach past that reading, even when the entire slice is silent.
# A final sentinel closes the last gap at the next reading, or leaves it open.
_GAPS = text(f"""
    WITH adjacent AS (
        SELECT greatest({_probe(HR, "<", ":lo")}, {_probe(MET, "<", ":lo")}) AS prior,
               least({_probe(HR, ">=", ":hi", "ASC")}, {_probe(MET, ">=", ":hi", "ASC")}) AS following
    ), carry AS (
        SELECT max({_COVERAGE_END}) AS covered
        FROM series_sample, adjacent
        WHERE data_source_id = :source AND series_type_definition_id IN ({HR}, {MET})
          AND recorded_at BETWEEN prior - interval '1 hour' AND prior
    ), readings AS (
        SELECT recorded_at, {_COVERAGE_END} AS covered
        FROM series_sample
        WHERE data_source_id = :source AND series_type_definition_id = {HR}
          AND recorded_at >= :lo AND recorded_at < :hi AND recorded_at <= :now
        UNION ALL
        SELECT recorded_at, {_COVERAGE_END} FROM series_sample
        WHERE data_source_id = :source AND series_type_definition_id = {MET}
          AND recorded_at >= :lo AND recorded_at < :hi AND recorded_at <= :now
        UNION ALL
        SELECT following, NULL FROM adjacent
    ), timeline AS (
        SELECT greatest((SELECT covered FROM carry),
                        max(covered) OVER (ORDER BY recorded_at ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))
                   AS gap_start, recorded_at AS gap_end
        FROM readings
    ), silences AS (
        SELECT gap_start, gap_end, coalesce(gap_end, :now) AS until
        FROM timeline
        WHERE gap_start < coalesce(gap_end, :now) AND gap_start < :hi AND coalesce(gap_end, :now) > :lo
    ), longest AS (
        SELECT DISTINCT ON (opening) gap_start, gap_end
        FROM silences JOIN unnest(CAST(:openings AS timestamptz[]), CAST(:closings AS timestamptz[]))
            AS windows(opening, closing) ON gap_start < closing AND until > opening
        ORDER BY opening, least(until, closing) - greatest(gap_start, opening) DESC, gap_start
    ), selected AS (
        SELECT gap_start, gap_end FROM silences WHERE until - gap_start >= interval '30 minutes'
        UNION SELECT gap_start, gap_end FROM longest
    )
    SELECT gap_start, gap_end, {_probe(HR, "<=", "gap_start")}, {_probe(MET, "<=", "gap_start")}
    FROM selected ORDER BY gap_start
""")


def gap_slice(
    db: DbSession, source: UUID, lo: datetime, hi: datetime, windows: list[tuple[datetime, datetime]], now: datetime
) -> list[Gap]:
    rows = db.execute(
        _GAPS,
        {
            "source": source,
            "lo": lo,
            "hi": hi,
            "now": now,
            "openings": [start for start, _ in windows],
            "closings": [end for _, end in windows],
        },
    )
    return [Gap(*row) for row in rows]
