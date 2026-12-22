"""Match COROS replays before the normal source-keyed sample and daily upserts."""

from collections import defaultdict
from datetime import date
from uuid import UUID

from sqlalchemy import DateTime, all_, any_, cast, delete, select, update
from sqlalchemy.dialects.postgresql import ARRAY

from app.database import DbSession
from app.integrations import rollup_queue
from app.models import DataSource, SeriesAggregate, SeriesSample
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.series_aggregate_repository import LOCAL_DAY
from app.schemas.enums import ComputedBy, DeviceType, PeriodKind, ProviderName, get_series_type_id
from app.schemas.model_crud.activities.data_point_series import CalendarPeriod, TimeSeriesSampleCreate
from app.utils.dates import local_date


def frozen_before(db: DbSession, source_ids: list[UUID]) -> date:
    # A retention batch may have removed this source's samples before the global cutoff advances.
    try:
        partial = max(rollup_queue.source_deleted_before(source_id) or date.min for source_id in source_ids)
    except Exception:
        # If retention status is unavailable, leave the original attribution intact.
        return date.max
    return max(partial, ArchivalSettingRepository().deleted_before(db) or date.min)


def reconcile_samples(db: DbSession, user_id: str, samples: list[TimeSeriesSampleCreate]) -> None:
    """Keep previous attribution on overlap, upgrading only the readings re-sent with a model."""
    if not samples:
        return
    sources = DataSourceRepository()
    sources.lock_users(db, ProviderName.COROS, {user_id})
    model = samples[0].device_model
    by_series: dict[tuple[int, bool], list[TimeSeriesSampleCreate]] = defaultdict(list)
    for sample in samples:
        if model:
            sample.device_type = DeviceType.WATCH
        by_series[get_series_type_id(sample.series_type), sample.period is not None].append(sample)

    # A daily value and an instantaneous HR sample can share both metric and timestamp.
    for (metric, daily), group in by_series.items():
        if daily:
            _reconcile_days(db, user_id, metric, group)
        else:
            _reconcile_points(db, user_id, metric, group)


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
    times = [s.recorded_at for s in group]
    filters = [
        SeriesSample.series_type_definition_id == metric,
        stamp == any_(cast(times, ARRAY(DateTime(timezone=True)))),
    ]
    stored = db.execute(
        select(stamp, DataSource.device_model, DataSource.id, SeriesSample.zone_offset)
        .select_from(SeriesSample)
        .join(DataSource, DataSource.id == SeriesSample.data_source_id)
        .where(
            DataSource.user_id == user_id,
            DataSource.provider == ProviderName.COROS,
            DataSource.device_model.is_distinct_from(model),
            *filters,
        )
    )
    stored_models = {}
    unknown_source = None
    cutoff = None
    for when, previous, source_id, offset in stored:
        if previous:
            stored_models[when] = previous
            continue
        if cutoff is None:
            cutoff = frozen_before(db, [source_id])
        if local_date(when, offset) < cutoff:
            stored_models[when] = None
            continue
        unknown_source = source_id
    if model and unknown_source:
        if stored_models:
            filters.append(stamp != all_(cast(list(stored_models), ARRAY(DateTime(timezone=True)))))
        target = DataSourceRepository().ensure_for_creator(db, group[0])
        move = (
            update(SeriesSample)
            .where(SeriesSample.data_source_id == unknown_source, *filters)
            .values(data_source_id=target.id)
        )
        moved = db.execute(move.returning(SeriesSample.recorded_at, SeriesSample.zone_offset))
        days = {local_date(at, offset) for at, offset in moved}
        # A rollup with no surviving samples would otherwise keep its old value.
        db.execute(
            delete(SeriesAggregate).where(
                SeriesAggregate.data_source_id == unknown_source,
                SeriesAggregate.series_type_definition_id == metric,
                SeriesAggregate.period_kind == PeriodKind.DAY,
                SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES,
                LOCAL_DAY.in_(days),
            )
        )
        rollup_queue.mark_dirty_days(db, [(unknown_source, day) for day in days])
    for sample in group:
        if sample.recorded_at in stored_models:
            sample.device_model = stored_models[sample.recorded_at]
            sample.device_type = DeviceType.WATCH if sample.device_model else None
