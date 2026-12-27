"""Provider-independent sleep records and OW persistence for pull-only MCP providers."""

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import and_, delete, or_, select, tuple_
from sqlalchemy.dialects.postgresql import insert

from app.constants.sleep import SleepStageType
from app.database import DbSession
from app.integrations.rollup_queue import source_deleted_before
from app.models import (
    DataSource,
    EventRecordAggregate,
    HealthScore,
    SampleOwner,
    SeriesAggregate,
    SeriesSample,
    SleepDetails,
)
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.sample_owners import SAMPLE_KEY, SAMPLE_ORDER
from app.repositories.series_aggregate_repository import LOCAL_DAY
from app.schemas.enums import (
    ComputedBy,
    DeviceType,  # fork-provider: coros
    EventCategory,
    HealthScoreCategory,
    PeriodKind,
    ProviderName,
    SeriesType,
    get_series_type_id,
)
from app.schemas.enums.aggregation_method import daily_total_flag
from app.schemas.model_crud.activities import CalendarPeriod, HealthScoreCreate, SleepStage
from app.schemas.model_crud.activities.data_point_series import SessionValue, TimeSeriesSampleCreate
from app.schemas.model_crud.activities.event_record import EventRecordCreate
from app.schemas.model_crud.activities.event_record_detail import EventRecordDetailCreate
from app.schemas.sync_status import SyncScope
from app.services.event_record_service import event_record_service
from app.services.providers.sync_247_result import Sync247Result
from app.services.providers.templates.base_247_data import Base247DataTemplate
from app.services.sleep_naps import SleepWindow, find_naps
from app.services.timeseries_service import timeseries_service
from app.utils.context import sync_run_var
from app.utils.conversion import sleep_seconds_to_minutes
from app.utils.dates import local_date, offset_of


def timezone(name: str | None) -> ZoneInfo | None:
    try:
        return ZoneInfo(name) if name else None
    except (ZoneInfoNotFoundError, ValueError, TypeError):
        return None


def local(dt: datetime, zone: ZoneInfo | None) -> datetime:
    if dt.tzinfo:
        return dt.astimezone(zone) if zone else dt
    if zone is None:
        raise ValueError("Missing timezone")
    return dt.replace(tzinfo=zone)


@dataclass
class Session:
    external_id: str
    start: datetime
    end: datetime
    nap: bool | None = None
    efficiency: Decimal | None = None
    asleep_minutes: int | None = None
    minutes: dict[str, int] = field(default_factory=dict)
    stages: list[SleepStage] = field(default_factory=list)
    samples: list[tuple[datetime, SeriesType, float]] = field(default_factory=list)
    breathing_disturbance_onsets: int | None = None  # fork-provider: orion_sleep

    def add_stage(self, label: str | None, start: datetime, end: datetime) -> None:
        stage = (label or "").lower()
        if stage not in ("deep", "light", "rem", "awake") or not self.start <= start < end <= self.end:
            return
        if self.stages and self.stages[-1].stage == stage and self.stages[-1].end_time == start:
            self.stages[-1].end_time = end
        else:
            self.stages.append(SleepStage(stage=SleepStageType(stage), start_time=start, end_time=end))

    def records(
        self, user_id: str, provider: str, display_name: str
    ) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
        start, end = self.start.astimezone(UTC), self.end.astimezone(UTC)
        elapsed_seconds = (end - start).total_seconds()
        record = EventRecordCreate(
            id=uuid4(),
            category=EventCategory.SLEEP,
            type="sleep_session",
            source_name=display_name,
            duration_seconds=int(elapsed_seconds),
            start_datetime=start,
            end_datetime=end,
            external_id=self.external_id,
            source=provider,
            user_id=user_id,
            zone_offset=offset_of(self.start),
        )
        seconds: dict[str, float] = {}
        for stage in self.stages:
            seconds[stage.stage] = seconds.get(stage.stage, 0) + (stage.end_time - stage.start_time).total_seconds()
        minutes = {key: sleep_seconds_to_minutes(value) for key, value in seconds.items()} | self.minutes
        asleep = self.asleep_minutes
        # Complete timelines also describe nights with zero REM or deep sleep.
        cursor = start
        for stage in self.stages:
            if stage.start_time != cursor:
                break
            cursor = stage.end_time
        if self.stages and cursor == end:
            # A missing stage on a fully covered timeline is a known zero on revision.
            for label in ("deep", "light", "rem", "awake"):
                minutes.setdefault(label, 0)
        if asleep is None and {"deep", "light", "rem"} <= self.minutes.keys():
            asleep = sum(self.minutes[k] for k in ("deep", "light", "rem"))
        elif asleep is None and cursor == end:
            asleep = sleep_seconds_to_minutes(elapsed_seconds - seconds.get("awake", 0))
        detail = EventRecordDetailCreate(
            record_id=record.id,
            sleep_time_in_bed_minutes=sleep_seconds_to_minutes(elapsed_seconds),
            sleep_total_duration_minutes=asleep,
            sleep_efficiency_score=self.efficiency,
            sleep_deep_minutes=minutes.get("deep"),
            sleep_light_minutes=minutes.get("light"),
            sleep_rem_minutes=minutes.get("rem"),
            sleep_awake_minutes=minutes.get("awake"),
            sleep_stages=self.stages or None,
            is_nap=self.nap or False,
        )
        return record, detail


@dataclass
class Night:
    day: date
    zone: ZoneInfo | None
    sessions: list[Session] = field(default_factory=list)
    averages: dict[SeriesType, float] = field(default_factory=dict)
    score: float | None = None


def _invalidate_rollups(db: DbSession, removed: Any, session_dates: dict[str, date]) -> None:
    # Rollups only overwrite metrics with surviving samples. Invalidate both
    # cached views even when a revision removed the last sample of a metric.
    sessions = set()
    days = set()
    # Retention freezes days and sessions by their respective local starts.
    cutoff = ArchivalSettingRepository().deleted_before(db) or date.min
    cutoffs: dict[UUID, date] = {}
    for record, source, metric, timestamp, offset in removed:
        if source not in cutoffs:
            cutoffs[source] = max(cutoff, source_deleted_before(source) or date.min)
        if session_dates[record] >= cutoffs[source]:
            sessions.add((UUID(record), metric))
        day = local_date(timestamp, offset)
        if day >= cutoffs[source]:
            days.add((source, metric, day))

    # Match scheduled rollup lock order, days before sessions.
    if days:
        db.execute(
            delete(SeriesAggregate)
            .where(
                SeriesAggregate.period_kind == PeriodKind.DAY,
                SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES,
                tuple_(SeriesAggregate.data_source_id, SeriesAggregate.series_type_definition_id, LOCAL_DAY).in_(days),
            )
            .execution_options(synchronize_session=False)
        )
    if sessions:
        db.execute(
            delete(EventRecordAggregate)
            .where(
                EventRecordAggregate.computed_by == ComputedBy.OPEN_WEARABLES,
                tuple_(EventRecordAggregate.record_id, EventRecordAggregate.series_type_definition_id).in_(sessions),
            )
            .execution_options(synchronize_session=False)
        )


class SleepData(Base247DataTemplate):
    display_name: str

    def _save(
        self, db: DbSession, user_id: str, nights: list[Night], *, device_model: str | None = None
    ) -> int:  # fork-provider: coros
        # Infer only missing flags, with adjacent nights available to OW's classifier.
        windows = []
        records = []
        for night in nights:
            for session in night.sessions:
                record, detail = session.records(user_id, self.provider_name, self.display_name)
                if device_model:  # fork-provider: coros
                    record.device_model = device_model  # fork-provider: coros
                    record.device_type = DeviceType.WATCH  # fork-provider: coros
                # Confirmed naps cannot be the classifier's main sleep.
                if session.nap is not True:
                    asleep = detail.sleep_total_duration_minutes
                    windows.append(
                        SleepWindow(
                            record.id,
                            record.start_datetime,
                            record.end_datetime,
                            record.zone_offset,
                            timedelta(minutes=asleep)
                            if asleep is not None
                            else record.end_datetime - record.start_datetime,
                        )
                    )
                records.append((night, session, record, detail))
        naps = find_naps(windows)
        provider = self.provider_name
        samples: list[TimeSeriesSampleCreate] = []
        replacements: set[tuple[str, int]] = set()
        stale_averages: set[tuple[datetime, int]] = set()
        outside_bounds = []
        session_dates = {}
        session_ids: dict[str, UUID] = {}
        prior = event_record_service.crud.get_by_external_ids(
            db, user_id, (session.external_id for _, session, _, _ in records), provider=provider
        )
        prior_bounds = {key: (row.start_datetime, row.end_datetime) for key, row in prior.items()}
        stale_sessions: set[tuple[UUID, int]] = set()
        revised_ids: set[UUID] = set()
        for night, session, record, detail in records:
            if session.nap is None:
                detail.is_nap = record.id in naps
            stored = event_record_service.create(db, record)
            detail.record_id = stored.id
            saved = event_record_service.create_detail(db, detail, detail_type=EventCategory.SLEEP)
            previous = prior_bounds.get(session.external_id)
            if (
                previous
                and previous != (record.start_datetime, record.end_datetime)
                and isinstance(saved, SleepDetails)
            ):
                # Generic upsert keeps omitted values. They describe the old bounds.
                for field_name in (
                    "sleep_stages",
                    "sleep_total_duration_minutes",
                    "sleep_awake_minutes",
                    "sleep_deep_minutes",
                    "sleep_light_minutes",
                    "sleep_rem_minutes",
                    "sleep_efficiency_score",
                ):
                    if getattr(detail, field_name) is None:
                        setattr(saved, field_name, None)
                db.flush()
            session_ids[session.external_id] = stored.id
            # Only a single-session average can supersede that session's epochs.
            if night.zone and len(night.sessions) == 1:
                replacements.update((str(stored.id), get_series_type_id(series)) for series in night.averages)
            stale_sessions.update((stored.id, get_series_type_id(series)) for _, series, _ in session.samples)
            # All provider event averages here were inferred from a single-session
            # day. Rebuild that attribution when its bounds or membership change.
            if len(night.sessions) > 1 or (previous and previous != (record.start_datetime, record.end_datetime)):
                revised_ids.add(stored.id)
            session_dates[str(stored.id)] = session.start.date()
            outside_bounds.append(
                and_(
                    SampleOwner.owner_id == str(stored.id),
                    or_(
                        SeriesSample.recorded_at < record.start_datetime,
                        SeriesSample.recorded_at >= record.end_datetime,
                    ),
                )
            )
            session_samples = session.samples
            if provider == ProviderName.ORION_SLEEP:  # fork-provider: orion_sleep
                # Replace legacy epochs even when the revision has no usable rate.
                disturbances = SeriesType.sleeping_breathing_disturbances
                replacements.add((str(stored.id), get_series_type_id(disturbances)))
                onsets = session.breathing_disturbance_onsets
                asleep = detail.sleep_total_duration_minutes
                if onsets is not None and asleep is not None and asleep > 0:
                    rate = onsets * 60 / asleep
                    session_samples = [*session.samples, (record.start_datetime, disturbances, rate)]
            for timestamp, series, value in session_samples:
                replacements.add((str(stored.id), get_series_type_id(series)))
                samples.append(
                    TimeSeriesSampleCreate(
                        user_id=user_id,
                        source=provider,
                        owner_id=str(stored.id),
                        recorded_at=timestamp,
                        zone_offset=offset_of(timestamp.astimezone(night.zone or session.start.tzinfo)),
                        series_type=series,
                        value=value,
                    )
                )
        for night in nights:
            if not night.zone:
                continue
            midnight = datetime.combine(night.day, time.min, night.zone)
            offset = offset_of(midnight)
            period = CalendarPeriod.of_date(night.day, offset)
            for session in night.sessions:
                stale_averages.update((period.start, get_series_type_id(series)) for _, series, _ in session.samples)
            # A day with one session can supply its own sleep physiology even
            # when local midnight falls outside the event.
            session_value = None
            if len(night.sessions) == 1:
                session_value = SessionValue(record_id=session_ids[night.sessions[0].external_id], stat="avg")
            for series, value in night.averages.items():
                samples.append(
                    TimeSeriesSampleCreate(
                        user_id=user_id,
                        source=provider,
                        recorded_at=midnight.astimezone(UTC),
                        zone_offset=offset,
                        series_type=series,
                        value=value,
                        period=period,
                        session=session_value,
                        is_daily_total=daily_total_flag(series, True),
                    )
                )
            if night.score is not None:
                score = HealthScoreCreate(
                    id=uuid4(),
                    user_id=user_id,
                    provider=ProviderName(provider),
                    category=HealthScoreCategory.SLEEP,
                    recorded_at=midnight.astimezone(UTC),
                    zone_offset=offset,
                    value=night.score,
                )
                statement = insert(HealthScore).values(score.model_dump())
                db.execute(
                    statement.on_conflict_do_update(
                        constraint="uq_health_score_user_provider_source_category_time",
                        set_={"value": statement.excluded.value, "zone_offset": statement.excluded.zone_offset},
                    )
                )
        sources = select(DataSource.id).where(DataSource.user_id == user_id, DataSource.provider == provider)
        if stale_averages:
            db.execute(
                delete(SeriesAggregate)
                .where(
                    SeriesAggregate.data_source_id.in_(sources),
                    SeriesAggregate.computed_by == ComputedBy.PROVIDER,
                    SeriesAggregate.period_kind == PeriodKind.DAY,
                    tuple_(SeriesAggregate.period_start, SeriesAggregate.series_type_definition_id).in_(stale_averages),
                )
                .execution_options(synchronize_session=False)
            )
        if outside_bounds:
            # Event writes above may commit. Keep the old grid until all of them
            # finish so replacement and insertion roll back together.
            stale = (
                select(*SAMPLE_ORDER, SampleOwner.owner_id)
                .select_from(SeriesSample)
                .join(SampleOwner, SAMPLE_KEY)
                .where(
                    SampleOwner.data_source_id.in_(sources),
                    or_(
                        *outside_bounds,
                        tuple_(SampleOwner.owner_id, SeriesSample.series_type_definition_id).in_(replacements),
                    ),
                )
                .order_by(*SAMPLE_ORDER)
                .with_for_update(of=(SeriesSample, SampleOwner))
                .subquery()
            )
            removed = db.execute(
                delete(SeriesSample)
                .where(
                    tuple_(*SAMPLE_ORDER)
                    == tuple_(stale.c.data_source_id, stale.c.series_type_definition_id, stale.c.recorded_at)
                )
                .returning(
                    stale.c.owner_id,
                    SeriesSample.data_source_id,
                    SeriesSample.series_type_definition_id,
                    SeriesSample.recorded_at,
                    SeriesSample.zone_offset,
                )
                .execution_options(synchronize_session=False)
            )
            _invalidate_rollups(db, removed, session_dates)
        if stale_sessions or revised_ids:
            db.execute(
                delete(EventRecordAggregate)
                .where(
                    EventRecordAggregate.computed_by == ComputedBy.PROVIDER,
                    or_(
                        EventRecordAggregate.record_id.in_(revised_ids),
                        tuple_(EventRecordAggregate.record_id, EventRecordAggregate.series_type_definition_id).in_(
                            stale_sessions
                        ),
                    ),
                )
                .execution_options(synchronize_session=False)
            )
        if samples:
            timeseries_service.bulk_create_samples(db, samples)
        return len(records)

    def load_and_save_all(
        self,
        db: DbSession,
        user_id: str,
        start_time: datetime | str | None = None,
        end_time: datetime | str | None = None,
        is_first_sync: bool = False,
    ) -> Sync247Result:
        start, end = self.resolve_window(start_time, end_time, default_days=30 if is_first_sync else 3)
        # Connect can request 90 days directly. Clamp that path as well as manual pulls.
        earliest = end - timedelta(days=30)
        # Live Celery pulls pass a cursor (now on first sync). Historical pulls
        # pass an explicit lower bound, including one-day manual requests.
        context = sync_run_var.get()
        if context and context.scope == SyncScope.LIVE:
            start = earliest if is_first_sync else min(start, end - timedelta(days=3))
        start = max(earliest, start)
        run = self.sync_run(db, user_id)
        with run.step("sleep", commit=True) as step:
            nights = self.process_sleep_data(db, user_id, start, end)
            step.record(self._save(db, user_id, [row["night"] for row in nights if row]))
        run.log_summary()
        return run.result

    def get_recovery_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_recovery(self, raw_recovery: dict[str, Any], user_id: str) -> dict[str, Any]:
        return {}

    def get_activity_samples(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_activity_samples(
        self, raw_samples: list[dict[str, Any]], user_id: str
    ) -> dict[str, list[dict[str, Any]]]:
        return {}

    def get_daily_activity_statistics(
        self, db: DbSession, user_id: str, start_date: datetime, end_date: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_daily_activity(self, raw_stats: dict[str, Any], user_id: str) -> dict[str, Any]:
        return {}
