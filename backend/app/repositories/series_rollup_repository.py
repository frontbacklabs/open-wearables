from collections.abc import Iterable, Iterator
from datetime import date, datetime, timedelta
from uuid import UUID

from sqlalchemy import Row, select, text

from app.constants.sdk_providers import SDK_PROVIDERS
from app.database import DbSession
from app.integrations import rollup_queue  # fork-provider: coros
from app.models import DataSource, EventRecordAggregate, SeriesAggregate
from app.repositories.aggregate_repository import AggregateRepository
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.local_day import OFFSET_REACH, every_series_type_sql, sample_day_sql, utc_midnight
from app.schemas.enums import (
    AGGREGATION_METHOD_BY_TYPE,
    AggregationMethod,
    ComputedBy,
    EventCategory,
    PeriodKind,
    ProviderName,
    get_series_type_id,
)
from app.schemas.model_crud.activities import CalendarPeriod
from app.utils.dates import local_date

# Days further apart than this are rolled up by separate range scans, and no scan covers more than a month:
# a month of 1 Hz data is a few million rows, and a run that overruns its time limit rolls back whole.
_MAX_GAP = timedelta(days=7)
_MAX_RUN = timedelta(days=31)

_STATS = """sum(s.value) AS sum, avg(s.value) AS avg, min(s.value) AS min, max(s.value) AS max,
    (array_agg(s.value ORDER BY s.recorded_at DESC))[1] AS last, count(*) AS count"""
_SAMPLE_DAY = sample_day_sql("s")

# A month of days: the last value and the first offset are read back by their instants through the unique index,
# as ordering every day's rows inside the aggregate (array_agg ... ORDER BY) sorts the whole range on disk.
_DAY_STATS = text(f"""
    WITH g AS (
        SELECT s.series_type_definition_id, {_SAMPLE_DAY} AS day, min(s.recorded_at) AS first_at,
            sum(s.value) AS sum, avg(s.value) AS avg, min(s.value) AS min, max(s.value) AS max,
            max(s.recorded_at) AS last_at, count(*) AS count
        FROM series_sample s
        WHERE s.data_source_id = :source_id AND {every_series_type_sql("s")}
            AND s.recorded_at >= :lo AND s.recorded_at < :hi
            AND {_SAMPLE_DAY} = ANY(:days)
        GROUP BY 1, 2
    )
    SELECT g.*,
        coalesce((SELECT f.zone_offset FROM series_sample f WHERE f.data_source_id = :source_id
            AND f.series_type_definition_id = g.series_type_definition_id AND f.recorded_at = g.first_at), '+00:00')
            AS zone_offset,
        (SELECT l.value FROM series_sample l WHERE l.data_source_id = :source_id
            AND l.series_type_definition_id = g.series_type_definition_id AND l.recorded_at = g.last_at) AS last
    FROM g
""")

# Retire the old key if a recomputed day's offset changed. A day with no samples keeps its row.
_DELETE_DAYS = text("""
    DELETE FROM series_aggregate a
    USING unnest(CAST(:days AS date[]), CAST(:type_ids AS integer[]), CAST(:starts AS timestamptz[]))
        AS recomputed(day, type_id, period_start)
    WHERE a.data_source_id = :source_id AND a.computed_by = :computed_by AND a.period_kind = :period_kind
        AND a.period_start >= :lo AND a.period_start < :hi AND a.series_type_definition_id = recomputed.type_id
        AND ((a.period_start AT TIME ZONE 'UTC') + a.zone_offset::interval)::date = recomputed.day
        AND a.period_start != recomputed.period_start
    RETURNING a.period_start, a.zone_offset
""")

# Locked before their rows are touched: a session deleted meanwhile would otherwise deadlock with the rollup.
_SESSIONS = text("""
    SELECT id, start_datetime, zone_offset,
        coalesce(((start_datetime AT TIME ZONE 'UTC') + coalesce(zone_offset, '+00:00')::interval)::date
            < CAST(:frozen_before AS date), false) AS frozen
    FROM event_record
    WHERE data_source_id = ANY(:source_ids) AND category = ANY(:categories) -- fork-provider: coros
        AND start_datetime < :hi AND end_datetime >= :lo
    ORDER BY id
    FOR KEY SHARE
""")


# One index range per session: joined plainly, a month of sessions makes the planner hash the whole sample table.
_SESSION_STATS = text(f"""
    SELECT er.id AS record_id, stats.*
    FROM event_record er
    CROSS JOIN LATERAL (
        SELECT s.series_type_definition_id, {_STATS}
        FROM series_sample s
        WHERE s.data_source_id = ANY(:source_ids) -- fork-provider: coros
            AND s.recorded_at >= er.start_datetime AND s.recorded_at <= er.end_datetime
            AND {every_series_type_sql("s")}
        GROUP BY 1
    ) stats
    WHERE er.id = ANY(:record_ids)
""")

# fork-provider: coros — matching instants on two sources count once, even in legacy imports.
_COROS_SESSION_STATS = text(f"""
    SELECT er.id AS record_id, stats.*
    FROM event_record er
    CROSS JOIN LATERAL (
        SELECT s.series_type_definition_id, {_STATS}
        FROM (
            SELECT DISTINCT ON (p.series_type_definition_id, p.recorded_at)
                p.series_type_definition_id, p.recorded_at, p.value
            FROM series_sample p
            WHERE p.data_source_id = ANY(:source_ids)
                AND p.recorded_at >= er.start_datetime AND p.recorded_at <= er.end_datetime
                AND {every_series_type_sql("p")}
            ORDER BY p.series_type_definition_id, p.recorded_at, p.data_source_id
        ) s
        GROUP BY 1
    ) stats
    WHERE er.id = ANY(:record_ids)
""")
# end fork-provider: coros

_DAYS_BEFORE = text(f"""
    SELECT DISTINCT {_SAMPLE_DAY} AS day FROM series_sample s
    WHERE s.data_source_id = :source_id AND {every_series_type_sql("s")}
        AND s.recorded_at < :hi AND {_SAMPLE_DAY} < :cutoff
""")

# Fork: sources without an owner are detached and waiting for the purge.
_SOURCES = text("SELECT id FROM data_source WHERE id > :after AND user_id IS NOT NULL ORDER BY id LIMIT :limit")
_SOURCES_REACHED = text(
    "SELECT count(*) FILTER (WHERE id <= :reached), count(*) FROM data_source WHERE user_id IS NOT NULL"
)

_SESSION_CATEGORIES = [EventCategory.SLEEP.value, EventCategory.WORKOUT.value]
# A sum is kept only where the series is summed: a day's heart rates added up mean nothing.
_SUMMED_TYPE_IDS = frozenset(
    get_series_type_id(series_type)
    for series_type, method in AGGREGATION_METHOD_BY_TYPE.items()
    if method is AggregationMethod.SUM
)


class SeriesRollupRepository:
    """Rolls a source's samples up into open_wearables rows: one per series and local day, one per series and
    sleep or workout. A series' day or session is recomputed from the samples stored now; one whose samples
    are all gone keeps its row, since nothing could replace it."""

    def __init__(self) -> None:
        self.series_aggregate_repo = AggregateRepository(SeriesAggregate)
        self.event_aggregate_repo = AggregateRepository(EventRecordAggregate)

    def roll_up(
        self, db_session: DbSession, source_id: UUID, days: Iterable[date], frozen_before: date | None = None
    ) -> set[date]:
        """Recompute the source's day and session rows; return the local days with changed aggregates.

        Days before ``frozen_before`` and sessions started before it have lost their samples to retention,
        so they are never recomputed: they only gain rows they lack, from whatever samples came late.

        SDK replacement and COROS reattribution share their writer lock with rollup until commit,
        so a day cannot regain a summary of samples it lost.
        """
        session_sources = self._lock_mutable_source(db_session, source_id)  # fork-provider: coros
        if not session_sources:  # Fork: detached, its rows are being purged
            return set()
        changed: set[date] = set()
        for run in _runs(sorted(set(days))):
            lo = utc_midnight(run[0]) - OFFSET_REACH
            hi = utc_midnight(run[-1]) + timedelta(days=1) + OFFSET_REACH
            changed.update(self._roll_up_days(db_session, source_id, run, lo, hi, frozen_before))
            # A partial COROS replay can split a sleep or workout across watches.  # fork-provider: coros
            changed.update(self._roll_up_sessions(db_session, session_sources, lo, hi, frozen_before))
        return changed

    def recalculate_days(self, db_session: DbSession, source_id: UUID, days: Iterable[date]) -> set[date]:
        """Recompute the source's day rows only, never its sessions', for the one-off repair of day rows (fork).

        The caller holds the locks of a rollup and leaves out the days retention has emptied."""
        changed: set[date] = set()
        for run in _runs(sorted(set(days))):
            lo = utc_midnight(run[0]) - OFFSET_REACH
            hi = utc_midnight(run[-1]) + timedelta(days=1) + OFFSET_REACH
            changed.update(self._roll_up_days(db_session, source_id, run, lo, hi, None))
        return changed

    @staticmethod
    def _lock_mutable_source(db_session: DbSession, source_id: UUID) -> list[UUID]:  # fork-provider: coros
        owner = db_session.execute(
            select(DataSource.user_id, DataSource.provider).where(DataSource.id == source_id)
        ).one_or_none()
        # fork-provider: coros — serialize the stats read and write with sample reassignment.
        if owner is None:
            return [source_id]
        if owner.user_id is None:
            return []
        provider = ProviderName(owner.provider)
        if provider.value in SDK_PROVIDERS or provider == ProviderName.COROS:  # fork-provider: coros
            DataSourceRepository.lock_users(db_session, provider, {owner.user_id})
        if provider == ProviderName.COROS:
            return list(
                db_session.scalars(
                    select(DataSource.id).where(DataSource.user_id == owner.user_id, DataSource.provider == provider)
                )
            )
        return [source_id]
        # end fork-provider: coros

    def sources(self, db_session: DbSession, after: UUID, limit: int) -> list[UUID]:
        """Data sources in id order, ``limit`` at a time after ``after``."""
        return list(db_session.execute(_SOURCES, {"after": after, "limit": limit}).scalars())

    def sources_reached(self, db_session: DbSession, reached: UUID | None) -> tuple[int, int]:
        """How many data sources a pass in id order has finished by ``reached``, and how many there are."""
        done, total = db_session.execute(_SOURCES_REACHED, {"reached": reached}).one()
        return done, total

    def days_before(self, db_session: DbSession, source_id: UUID, cutoff: date) -> list[date]:
        """Local days before ``cutoff`` on which the source still has samples."""
        hi = utc_midnight(cutoff) + OFFSET_REACH
        rows = db_session.execute(_DAYS_BEFORE, {"source_id": source_id, "hi": hi, "cutoff": cutoff})
        return [row.day for row in rows]

    def _roll_up_days(
        self,
        db_session: DbSession,
        source_id: UUID,
        days: list[date],
        lo: datetime,
        hi: datetime,
        frozen_before: date | None,
    ) -> set[date]:
        fresh = [day for day in days if frozen_before is None or day >= frozen_before]
        params = {"source_id": source_id, "lo": lo, "hi": hi, "days": days}
        rows: dict[bool, list[dict]] = {True: [], False: []}
        recomputed: list[tuple[date, int, datetime]] = []
        days_by_start: dict[datetime, date] = {}
        for row in db_session.execute(_DAY_STATS, params):
            period = CalendarPeriod.of_date(row.day, row.zone_offset)
            if row.day in fresh:
                recomputed.append((row.day, row.series_type_definition_id, period.start))
            days_by_start[period.start] = row.day
            rows[row.day in fresh].append(
                {
                    "data_source_id": source_id,
                    "series_type_definition_id": row.series_type_definition_id,
                    "period_kind": PeriodKind.DAY,
                    "period_start": period.start,
                    "period_end": period.end,
                    "zone_offset": period.zone_offset,
                    "computed_by": ComputedBy.OPEN_WEARABLES,
                    **_stats(row),
                }
            )
        changed: set[date] = set()
        if recomputed:
            deleted = db_session.execute(
                _DELETE_DAYS,
                {
                    **params,
                    "days": [day for day, _, _ in recomputed],
                    "type_ids": [type_id for _, type_id, _ in recomputed],
                    "starts": [start for _, _, start in recomputed],
                    "computed_by": ComputedBy.OPEN_WEARABLES,
                    "period_kind": PeriodKind.DAY,
                },
            )
            changed.update(local_date(row.period_start, row.zone_offset) for row in deleted)
        index = self.series_aggregate_repo.key_columns.index("period_start")
        changed.update(days_by_start[key[index]] for key in self._write(self.series_aggregate_repo, db_session, rows))
        return changed

    def _roll_up_sessions(
        self,
        db_session: DbSession,
        source_ids: list[UUID],
        lo: datetime,
        hi: datetime,
        frozen_before: date | None,
    ) -> set[date]:
        params = {
            "source_ids": source_ids,  # fork-provider: coros
            "lo": lo,
            "hi": hi,
            "categories": _SESSION_CATEGORIES,  # fork-provider: coros
            "frozen_before": frozen_before,
        }
        sessions = {row.id: row for row in db_session.execute(_SESSIONS, params)}
        if not sessions:
            return set()
        rows: dict[bool, list[dict]] = {True: [], False: []}
        archived = (
            _archived_session_metrics(db_session, source_ids, list(sessions)) if len(source_ids) > 1 else set()
        )  # fork-provider: coros
        # The planner prices a batch of sessions high enough to JIT-compile it; compilation costs
        # far more than the short index ranges the query actually reads.
        db_session.execute(text("SET LOCAL jit = off"))
        for row in db_session.execute(
            _COROS_SESSION_STATS if len(source_ids) > 1 else _SESSION_STATS,
            {"record_ids": list(sessions), "source_ids": source_ids},
        ):  # fork-provider: coros
            key = (row.record_id, row.series_type_definition_id)  # fork-provider: coros
            rows[not sessions[row.record_id].frozen and key not in archived].append(  # fork-provider: coros
                {
                    "record_id": row.record_id,
                    "series_type_definition_id": row.series_type_definition_id,
                    "computed_by": ComputedBy.OPEN_WEARABLES,
                    **_stats(row),
                }
            )
        index = self.event_aggregate_repo.key_columns.index("record_id")
        return {
            local_date(sessions[key[index]].start_datetime, sessions[key[index]].zone_offset)
            for key in self._write(self.event_aggregate_repo, db_session, rows)
        }

    @staticmethod
    def _write(repo: AggregateRepository, db_session: DbSession, rows: dict[bool, list[dict]]) -> list[tuple]:
        return repo.replace(db_session, rows[True]) + repo.insert_missing_keys(db_session, rows[False])


# fork-provider: coros — retention deletes sources sequentially. A source cutoff only
# applies to metrics rolled up on a deleted local day that intersects this session.
def _archived_session_metrics(db: DbSession, sources: list[UUID], records: list[UUID]) -> set[tuple[UUID, int]]:
    # Let an unavailable watermark abort the batch before retention deletes any samples.
    cutoffs = [rollup_queue.source_deleted_before(source) or date.min for source in sources]
    # Retention commits the deletion before writing the watermark. Also check for missing
    # samples on the source's local day. A clock change can move its last reading past
    # period_end, which uses the first reading's offset for the entire day.
    query = text(f"""
        SELECT DISTINCT er.id, a.series_type_definition_id
        FROM unnest(CAST(:sources AS uuid[]), CAST(:cutoffs AS date[])) AS deleted(source_id, cutoff)
        JOIN series_aggregate a ON a.data_source_id = deleted.source_id
            AND a.computed_by = 'open_wearables' AND a.period_kind = 'day'
        CROSS JOIN LATERAL (
            SELECT ((a.period_start AT TIME ZONE 'UTC') + a.zone_offset::interval)::date AS day
        ) local_day
        JOIN event_record er ON local_day.day BETWEEN
            ((er.start_datetime AT TIME ZONE 'UTC') + coalesce(er.zone_offset, '+00:00')::interval)::date
            AND ((er.end_datetime AT TIME ZONE 'UTC') + coalesce(er.zone_offset, '+00:00')::interval)::date
        WHERE er.id = ANY(:records) AND (local_day.day < deleted.cutoff OR a.count > (
            SELECT count(*) FROM series_sample s
            WHERE s.data_source_id = a.data_source_id
                AND s.series_type_definition_id = a.series_type_definition_id
                AND s.recorded_at >= (local_day.day::timestamp AT TIME ZONE 'UTC') - :reach
                AND s.recorded_at < ((local_day.day + 1)::timestamp AT TIME ZONE 'UTC') + :reach
                AND {sample_day_sql("s")} = local_day.day
        ))
    """)
    params = {"sources": sources, "cutoffs": cutoffs, "records": records, "reach": OFFSET_REACH}
    return {(record, metric) for record, metric in db.execute(query, params)}


# end fork-provider: coros


def _stats(row: Row) -> dict:
    stats = {column: getattr(row, column) for column in ("sum", "avg", "min", "max", "last", "count")}
    if row.series_type_definition_id not in _SUMMED_TYPE_IDS:
        stats["sum"] = None
    return stats


def _runs(days: list[date]) -> Iterator[list[date]]:
    """Split sorted days where they are more than a week apart, and every month, so each range scan stays short."""
    run: list[date] = []
    for day in days:
        if run and (day - run[-1] > _MAX_GAP or day - run[0] >= _MAX_RUN):
            yield run
            run = []
        run.append(day)
    if run:
        yield run
