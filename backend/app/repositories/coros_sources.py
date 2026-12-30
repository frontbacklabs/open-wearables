"""Match COROS replays before the normal source-keyed sample and daily upserts."""

from collections import defaultdict
from datetime import date, datetime
from uuid import UUID

from sqlalchemy import DateTime, any_, cast, delete, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY

from app.database import DbSession
from app.integrations import rollup_queue
from app.models import DataSource, SeriesAggregate, SeriesSample
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.data_source_repository import DataSourceRepository, waiting_for_syncs
from app.repositories.local_day import OFFSET_REACH, sample_day_sql
from app.repositories.series_aggregate_repository import LOCAL_DAY
from app.schemas.enums import ComputedBy, DeviceType, PeriodKind, ProviderName, get_series_type_id
from app.schemas.model_crud.activities.data_point_series import CalendarPeriod, TimeSeriesSampleCreate
from app.utils.dates import local_date


def _frozen_before(db: DbSession, source_id: UUID, *, unavailable: date = date.max) -> date:
    # A retention batch may have removed this source's samples before the global cutoff advances.
    try:
        partial = rollup_queue.source_deleted_before(source_id)
    except Exception:
        # Keep attribution in place by default. The archive check can also see missing raw rows.
        partial = unavailable
    return max(partial or date.min, ArchivalSettingRepository().deleted_before(db) or date.min)


def reconcile_samples(db: DbSession, user_id: str, samples: list[TimeSeriesSampleCreate]) -> None:
    """Keep previous attribution on overlap, upgrading only the readings re-sent with a model."""
    if not samples:
        return
    sources = DataSourceRepository()
    with waiting_for_syncs(db):
        sources.lock_users(db, ProviderName.COROS, {user_id})
    model = samples[0].device_model
    by_series: dict[tuple[int, bool], list[TimeSeriesSampleCreate]] = defaultdict(list)
    for sample in samples:
        if model:
            sample.device_type = DeviceType.WATCH
        by_series[get_series_type_id(sample.series_type), sample.period is not None].append(sample)

    samples.clear()
    # A daily value and an instantaneous HR sample can share both metric and timestamp.
    for (metric, daily), group in by_series.items():
        if daily:
            _reconcile_days(db, user_id, metric, group)
        else:
            _reconcile_points(db, user_id, metric, group)
        samples.extend(group)


def _archived_days(db: DbSession, user_id: str, metric: int, days: set[date]) -> set[date]:
    """A frozen metric has no instant-level provenance. Never reconstruct it on a second source."""
    # Deletion can commit before the source watermark is written. Check the remaining
    # samples against the daily count as well, using their own offsets across DST.
    query = text(f"""
        SELECT a.data_source_id, local_day.day, a.count > (
            SELECT count(*) FROM series_sample s
            WHERE s.data_source_id = a.data_source_id AND s.series_type_definition_id = :metric
                AND s.recorded_at >= (local_day.day::timestamp AT TIME ZONE 'UTC') - :reach
                AND s.recorded_at < ((local_day.day + 1)::timestamp AT TIME ZONE 'UTC') + :reach
                AND {sample_day_sql("s")} = local_day.day
        ) AS missing
        FROM series_aggregate a JOIN data_source ds ON ds.id = a.data_source_id
        CROSS JOIN LATERAL (
            SELECT ((a.period_start AT TIME ZONE 'UTC') + a.zone_offset::interval)::date AS day
        ) local_day
        WHERE ds.user_id = :user_id AND ds.provider = 'coros'
            AND a.series_type_definition_id = :metric AND a.computed_by = 'open_wearables'
            AND a.period_kind = 'day' AND local_day.day = ANY(:days)
    """)
    rows = db.execute(query, {"user_id": user_id, "metric": metric, "days": list(days), "reach": OFFSET_REACH}).all()
    sources = {row.data_source_id for row in rows}
    cutoffs = {source: _frozen_before(db, source, unavailable=date.min) for source in sources}
    return {row.day for row in rows if row.missing or row.day < cutoffs[row.data_source_id]}


def _reconcile_days(db: DbSession, user_id: str, metric: int, group: list[TimeSeriesSampleCreate]) -> None:
    # A change of account zone moves UTC midnight without changing the provider's date.
    dates = [local_date(s.period.start, s.period.zone_offset) for s in group if s.period]
    filters = [
        SeriesAggregate.series_type_definition_id == metric,
        SeriesAggregate.period_kind == PeriodKind.DAY,
        SeriesAggregate.computed_by == ComputedBy.PROVIDER,
        LOCAL_DAY.in_(dates),
    ]
    stored = db.execute(
        select(LOCAL_DAY, DataSource.device_model, SeriesAggregate.id, SeriesAggregate.zone_offset)
        .select_from(SeriesAggregate)
        .join(DataSource, DataSource.id == SeriesAggregate.data_source_id)
        .where(DataSource.user_id == user_id, DataSource.provider == ProviderName.COROS, *filters)
        # Keep known attribution and match get_day_rows' latest period for legacy duplicates.
        .order_by(DataSource.device_model.is_(None), SeriesAggregate.period_start.desc(), SeriesAggregate.id)
    )
    by_date = {}
    duplicates = []
    for day, model, row_id, offset in stored:
        if day in by_date:
            duplicates.append(row_id)
        else:
            by_date[day] = (model, row_id, offset)
    if duplicates:
        db.execute(delete(SeriesAggregate).where(SeriesAggregate.id.in_(duplicates)))
    unknown = {row_id for model, row_id, _ in by_date.values() if model is None}
    if unknown and group[0].device_model:
        target = DataSourceRepository().ensure_for_creator(db, group[0])
        db.execute(update(SeriesAggregate).where(SeriesAggregate.id.in_(unknown)).values(data_source_id=target.id))
    for sample, day in zip(group, dates, strict=True):
        if day not in by_date:
            continue
        previous, _, offset = by_date[day]
        if previous:
            sample.device_model = previous
            sample.device_type = DeviceType.WATCH
        # Reuse the persisted period key so the normal upsert revises exactly one total.
        period = CalendarPeriod.of_date(day, offset)
        sample.period = period
        sample.recorded_at = period.start
        sample.zone_offset = period.zone_offset


def _reconcile_points(db: DbSession, user_id: str, metric: int, group: list[TimeSeriesSampleCreate]) -> None:
    model = group[0].device_model
    stamp = SeriesSample.recorded_at
    incoming = {s.recorded_at: local_date(s.recorded_at, s.zone_offset) for s in group}
    stored = db.execute(
        select(stamp, DataSource.device_model, DataSource.id, SeriesSample.zone_offset)
        .select_from(SeriesSample)
        .join(DataSource, DataSource.id == SeriesSample.data_source_id)
        .where(
            DataSource.user_id == user_id,
            DataSource.provider == ProviderName.COROS,
            SeriesSample.series_type_definition_id == metric,
            stamp == any_(cast(list(incoming), ARRAY(DateTime(timezone=True)))),
        )
    )
    # Check both sides of a midnight correction before retiring any old rollup.
    previous = [(at, name, source, local_date(at, offset)) for at, name, source, offset in stored]
    days = set(incoming.values()) | {day for _, _, _, day in previous}
    archived = _archived_days(db, user_id, metric, days)
    blocked = {at for at, _, _, day in previous if day in archived}
    group[:] = [s for s in group if s.recorded_at not in blocked and incoming[s.recorded_at] not in archived]
    if not group:
        return

    stored_models: dict[datetime, str | None] = {at: name for at, name, _, _ in previous if name}
    invalidated: dict[UUID, set[date]] = defaultdict(set)
    moves: dict[UUID, list[datetime]] = defaultdict(list)
    cutoffs: dict[UUID, date] = {}
    for at, name, source, day in previous:
        if at in blocked or incoming[at] in archived:
            continue
        if day != incoming[at]:
            invalidated[source].add(day)
        if name or not model or at in stored_models:
            continue
        if source not in cutoffs:
            cutoffs[source] = _frozen_before(db, source)
        if day < cutoffs[source]:
            stored_models[at] = None
        else:
            moves[source].append(at)
            invalidated[source].add(day)

    for source, times in moves.items():
        target = DataSourceRepository().ensure_for_creator(db, group[0])
        db.execute(
            update(SeriesSample)
            .where(
                SeriesSample.data_source_id == source,
                SeriesSample.series_type_definition_id == metric,
                stamp == any_(cast(times, ARRAY(DateTime(timezone=True)))),
            )
            .values(data_source_id=target.id)
        )
    for source, old_days in invalidated.items():
        # A rollup with no surviving samples would otherwise keep its old value.
        db.execute(
            delete(SeriesAggregate).where(
                SeriesAggregate.data_source_id == source,
                SeriesAggregate.series_type_definition_id == metric,
                SeriesAggregate.period_kind == PeriodKind.DAY,
                SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES,
                LOCAL_DAY.in_(old_days),
            )
        )
        rollup_queue.mark_dirty_days(db, [(source, day) for day in old_days])
    for sample in group:
        if sample.recorded_at in stored_models:
            sample.device_model = stored_models[sample.recorded_at]
            sample.device_type = DeviceType.WATCH if sample.device_model else None
