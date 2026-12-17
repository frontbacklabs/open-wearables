"""Provider-independent sleep records and OW persistence for pull-only MCP providers."""

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.constants.sleep import SleepStageType
from app.database import DbSession
from app.schemas.enums import EventCategory, HealthScoreCategory, ProviderName, SeriesType
from app.schemas.enums.aggregation_method import daily_total_flag
from app.schemas.model_crud.activities import CalendarPeriod, HealthScoreCreate, SleepStage
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.model_crud.activities.event_record import EventRecordCreate
from app.schemas.model_crud.activities.event_record_detail import EventRecordDetailCreate
from app.services.event_record_service import event_record_service
from app.services.health_score_service import health_score_service
from app.services.providers.sync_247_result import Sync247Result
from app.services.providers.templates.base_247_data import Base247DataTemplate
from app.services.timeseries_service import timeseries_service
from app.utils.dates import offset_of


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
        duration = int((end - start).total_seconds())
        record = EventRecordCreate(
            id=uuid4(),
            category=EventCategory.SLEEP,
            type="sleep_session",
            source_name=display_name,
            duration_seconds=duration,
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
        minutes = {key: round(value / 60) for key, value in seconds.items()} | self.minutes
        asleep = self.asleep_minutes
        if asleep is None and {"deep", "light", "rem"} <= minutes.keys():
            asleep = sum(minutes[k] for k in ("deep", "light", "rem"))
        detail = EventRecordDetailCreate(
            record_id=record.id,
            sleep_time_in_bed_minutes=duration // 60,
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


class SleepData(Base247DataTemplate):
    display_name: str

    def _save(self, db: DbSession, user_id: str, night: Night) -> int:
        provider = self.provider_name
        samples: list[TimeSeriesSampleCreate] = []
        for session in night.sessions:
            record, detail = session.records(user_id, provider, self.display_name)
            stored = event_record_service.create(db, record)
            detail.record_id = stored.id
            event_record_service.create_detail(db, detail, detail_type=EventCategory.SLEEP)
            if session.nap is None:
                event_record_service.reclassify_sleep_naps_after_write(db, user_id, stored)
            for timestamp, series, value in session.samples:
                samples.append(
                    TimeSeriesSampleCreate(
                        user_id=user_id,
                        source=provider,
                        recorded_at=timestamp,
                        zone_offset=offset_of(timestamp.astimezone(night.zone or session.start.tzinfo)),
                        series_type=series,
                        value=value,
                    )
                )
        if night.zone:
            midnight = datetime.combine(night.day, time.min, night.zone)
            offset = offset_of(midnight)
            period = CalendarPeriod.of_date(night.day, offset)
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
                        is_daily_total=daily_total_flag(series, True),
                    )
                )
            if night.score is not None:
                health_score_service.bulk_create(
                    db,
                    [
                        HealthScoreCreate(
                            id=uuid4(),
                            user_id=user_id,
                            provider=ProviderName(provider),
                            category=HealthScoreCategory.SLEEP,
                            recorded_at=midnight.astimezone(UTC),
                            zone_offset=offset,
                            value=night.score,
                        )
                    ],
                )
        if samples:
            timeseries_service.bulk_create_samples(db, samples)
        return len(night.sessions)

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
        start = earliest if is_first_sync else max(earliest, min(start, end - timedelta(days=3)))
        run = self.sync_run(db, user_id)
        with run.step("sleep", commit=True) as step:
            nights = self.process_sleep_data(db, user_id, start, end)
            step.record(sum(self._save(db, user_id, row["night"]) for row in nights if row))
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
