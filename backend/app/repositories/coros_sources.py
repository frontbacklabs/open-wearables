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
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.utils.dates import local_date


def _frozen_before(db: DbSession, source_id: UUID) -> date:
    # A retention batch may have removed this source's samples before the global cutoff advances.
    try:
        partial = rollup_queue.source_deleted_before(source_id)
    except Exception:
        # If retention status is unavailable, leave the original attribution intact.
        return date.max
    return max(partial or date.min, ArchivalSettingRepository().deleted_before(db) or date.min)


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
        table = SeriesAggregate if daily else SeriesSample
        stamp = SeriesAggregate.period_start if daily else SeriesSample.recorded_at
        times = [s.period.start if s.period else s.recorded_at for s in group]
        filters = [
            table.series_type_definition_id == metric,
            stamp == any_(cast(times, ARRAY(DateTime(timezone=True)))),
        ]
        if daily:
            filters.extend(
                [SeriesAggregate.period_kind == PeriodKind.DAY, SeriesAggregate.computed_by == ComputedBy.PROVIDER]
            )
        stored = db.execute(
            select(stamp, DataSource.device_model, DataSource.id, table.zone_offset)
            .select_from(table)
            .join(DataSource, DataSource.id == table.data_source_id)
            .where(
                DataSource.user_id == user_id,
                DataSource.provider == ProviderName.COROS,
                DataSource.device_model.is_distinct_from(model),
                *filters,
            )
        )
        stored_models = {}
        unknown_source = None
        frozen_before = None
        for when, previous, source_id, offset in stored:
            if previous:
                stored_models[when] = previous
                continue
            if not daily:
                if frozen_before is None:
                    frozen_before = _frozen_before(db, source_id)
                if local_date(when, offset) < frozen_before:
                    stored_models[when] = None
                    continue
            unknown_source = source_id
        if model and unknown_source:
            if frozen_before and frozen_before > date.min:
                filters.append(stamp != all_(cast(list(stored_models), ARRAY(DateTime(timezone=True)))))
            target = sources.ensure_for_creator(db, group[0])
            move = (
                update(table).where(table.data_source_id == unknown_source, *filters).values(data_source_id=target.id)
            )
            if daily:
                db.execute(move)
            else:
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
        for sample, when in zip(group, times, strict=True):
            if when in stored_models:
                sample.device_model = stored_models[when]
                sample.device_type = DeviceType.WATCH if stored_models[when] else None
