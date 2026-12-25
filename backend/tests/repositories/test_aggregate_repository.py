import importlib
import json
from collections.abc import Callable, Iterable
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import call, patch
from uuid import UUID, uuid4

import pytest
from celery.exceptions import SoftTimeLimitExceeded
from pytest_mock import MockerFixture
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.orm import Session

from app.integrations import rollup_queue
from app.integrations.celery.tasks.archival_task import roll_up_queued_days
from app.integrations.redis_client import get_redis_client
from app.integrations.rollup_queue import (
    DELETED_BEFORE_KEY,
    DIRTY_DAYS_KEY,
    FAILED_ATTEMPTS_KEY,
    HELD_DAYS_KEY,
    IN_PROGRESS_KEY,
    MAX_ROLLUP_ATTEMPTS,
    QUEUED_SOURCES_KEY,
    RETRY_WAITS_SECONDS,
    clear_dirty_days,
    finish_dirty_days,
    has_dirty_days,
    hold_failed_days,
    mark_dirty_days,
    mark_source_deleted_before,
    pop_dirty_days,
    queued_days,
    recover_dirty_days,
    requeue_dirty_days,
)
from app.models import (
    DataPointSeriesArchive,
    DataSource,
    EventRecord,
    EventRecordAggregate,
    EventRecordDetail,
    SeriesAggregate,
    SeriesSample,
    SeriesTypeDefinition,
    WorkoutDetails,
)
from app.models.archival_setting import ArchivalSetting
from app.repositories import (
    AggregateRepository,
    DataPointSeriesRepository,
    DataSourceRepository,
    EventRecordDetailRepository,
)
from app.repositories.data_migration_repository import DataMigrationRepository
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.local_day import sample_day_sql
from app.repositories.series_aggregate_repository import (
    _SAMPLE_DAYS,
    _SAMPLE_DAYS_OF,
    SeriesAggregateRepository,
    _missing_day_params,
    _pair_params,
    _sample_day,
    daily_activity,
)
from app.repositories.series_rollup_repository import SeriesRollupRepository, _runs
from app.schemas.enums import (
    AggregationMethod,
    ComputedBy,
    PeriodKind,
    ProviderName,
    SeriesType,
    get_series_type_id,
)
from app.schemas.model_crud.activities import (
    CalendarPeriod,
    EventRecordCreate,
    EventRecordDetailCreate,
    EventRecordQueryParams,
    SessionValue,
    TimeSeriesQueryParams,
    TimeSeriesSampleCreate,
)
from app.services.aggregate_backfill_service import BACKFILL_MIGRATION, aggregate_backfill_service
from app.services.archival_service import archival_service
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    SeriesTypeDefinitionFactory,
    UserFactory,
    provider_day,
    roll_up_everything,
)

# app.services exports the service instance under the module's name, so patch the module itself.
_ARCHIVAL_SERVICE = importlib.import_module("app.services.archival_service")

DAY = date(2099, 1, 1)

# The pre-FRO-3090 aggregate shape, kept as the oracle for the rewritten production SQL.
_LEGACY_SAMPLE_DAYS = text(f"""
    SELECT c.source_id AS data_source_id, c.type_id AS series_type_definition_id, d.*
    FROM unnest(CAST(:type_ids AS integer[]), CAST(:source_ids AS uuid[])) AS c(type_id, source_id)
    CROSS JOIN LATERAL (
        SELECT {sample_day_sql("s")} AS day, sum(s.value) AS sum, avg(s.value) AS avg, min(s.value) AS min,
            max(s.value) AS max, count(*) AS count, (array_agg(s.value ORDER BY s.recorded_at DESC))[1] AS last,
            min(s.zone_offset) AS zone_offset
        FROM series_sample s
        WHERE s.data_source_id = c.source_id AND s.series_type_definition_id = c.type_id
            AND s.recorded_at >= :lo AND s.recorded_at < :hi
            AND {sample_day_sql("s")} BETWEEN :first_day AND :last_day
        GROUP BY 1
    ) d
""")

_LEGACY_SAMPLE_DAYS_OF = text(f"""
    SELECT c.source_id AS data_source_id, c.type_id AS series_type_definition_id, d.*
    FROM unnest(CAST(:type_ids AS integer[]), CAST(:source_ids AS uuid[])) AS c(type_id, source_id)
    CROSS JOIN LATERAL (
        SELECT {sample_day_sql("s")} AS day, sum(s.value) AS sum, avg(s.value) AS avg, min(s.value) AS min,
            max(s.value) AS max, count(*) AS count, (array_agg(s.value ORDER BY s.recorded_at DESC))[1] AS last,
            min(s.zone_offset) AS zone_offset
        FROM series_sample s
        WHERE s.data_source_id = c.source_id AND s.series_type_definition_id = c.type_id
            AND s.recorded_at >= :lo AND s.recorded_at < :hi
            AND {sample_day_sql("s")} BETWEEN :first_day AND :last_day
            AND {sample_day_sql("s")} = ANY(:days)
        GROUP BY 1
    ) d
""")


# The full-range scan before we bounded each pair to its missing local days.
_FULL_SAMPLE_DAYS = text(f"""
    SELECT c.source_id AS data_source_id, c.type_id AS series_type_definition_id,
        d.day, d.sum, d.avg, d.min, d.max, d.count, d.last, d.zone_offset
    FROM unnest(CAST(:type_ids AS integer[]), CAST(:source_ids AS uuid[])) AS c(type_id, source_id)
    CROSS JOIN LATERAL (
        SELECT grouped.*,
            (SELECT l.value FROM series_sample l
             WHERE l.data_source_id = c.source_id AND l.series_type_definition_id = c.type_id
                AND l.recorded_at = grouped.last_at) AS last
        FROM (
            SELECT {sample_day_sql("s")} AS day, sum(s.value) AS sum, avg(s.value) AS avg, min(s.value) AS min,
                max(s.value) AS max, count(*) AS count, max(s.recorded_at) AS last_at,
                min(s.zone_offset) AS zone_offset
            FROM series_sample s
            WHERE s.data_source_id = c.source_id AND s.series_type_definition_id = c.type_id
                AND s.recorded_at >= :lo AND s.recorded_at < :hi
            GROUP BY 1
            OFFSET 0
        ) grouped
        WHERE grouped.day BETWEEN :first_day AND :last_day
    ) d
""")


class TestCalendarPeriod:
    def test_a_date_without_offset_is_its_utc_day(self) -> None:
        period = CalendarPeriod.of_date(DAY)

        assert (period.start, period.end, period.zone_offset) == (
            datetime(2099, 1, 1, tzinfo=timezone.utc),
            datetime(2099, 1, 2, tzinfo=timezone.utc),
            "+00:00",
        )

    def test_a_date_with_offset_starts_at_local_midnight(self) -> None:
        period = CalendarPeriod.of_date("2099-01-01", "-05:00")

        assert period.start == datetime(2099, 1, 1, 5, tzinfo=timezone.utc)
        # What readers do in SQL: the UTC instant plus the offset gives the local date.
        assert (period.start.astimezone(timezone.utc) + timedelta(hours=-5)).date() == DAY

    def test_a_local_day_keeps_the_length_the_provider_reports(self) -> None:
        start = datetime(2099, 3, 28, 23, tzinfo=timezone.utc)

        period = CalendarPeriod.local_day(start, 82800, "+01:00")

        assert (period.end - period.start, period.zone_offset) == (timedelta(hours=23), "+01:00")

    def test_utc_spelled_z_is_the_zero_offset(self) -> None:
        # Whoop sends "Z" for a UTC cycle; the sample's ZoneOffset accepts it, so must the period.
        start = datetime(2099, 1, 1, tzinfo=timezone.utc)

        assert CalendarPeriod.local_day(start, zone_offset="Z").zone_offset == "+00:00"
        assert CalendarPeriod.of_date(DAY, "Z").start == start
        assert CalendarPeriod(start=start, end=start + timedelta(days=1), zone_offset="Z").zone_offset == "+00:00"


class TestAggregateRepository:
    def _row(self, source_id: object, computed_by: ComputedBy, day: date = DAY, **stats: Decimal) -> dict:
        period = CalendarPeriod.of_date(day)
        return {
            "data_source_id": source_id,
            "series_type_definition_id": get_series_type_id(SeriesType.steps),
            "period_kind": PeriodKind.DAY,
            "period_start": period.start,
            "period_end": period.end,
            "zone_offset": period.zone_offset,
            "computed_by": computed_by,
            "count": 1,
            **stats,
        }

    def test_the_same_period_is_refreshed_in_place(self, db: Session) -> None:
        source = DataSourceFactory()
        repo = AggregateRepository(SeriesAggregate)

        repo.upsert(db, [self._row(source.id, ComputedBy.PROVIDER, sum=Decimal("8000"))])
        repo.upsert(db, [self._row(source.id, ComputedBy.PROVIDER, sum=Decimal("8432"))])

        assert [(row.sum, row.avg) for row in db.query(SeriesAggregate)] == [(Decimal("8432"), None)]

    def test_a_statistic_past_the_old_column_is_kept_at_seven_places(self, db: Session) -> None:
        source = DataSourceFactory()
        repo = AggregateRepository(SeriesAggregate)

        repo.upsert(
            db,
            [self._row(source.id, ComputedBy.OPEN_WEARABLES, sum=Decimal("20412345.5"), avg=Decimal(2) / Decimal(3))],
        )

        assert [(row.sum, row.avg) for row in db.query(SeriesAggregate)] == [
            (Decimal("20412345.5"), Decimal("0.6666667"))
        ]

    def test_provider_and_own_values_for_one_day_stay_apart(self, db: Session) -> None:
        source = DataSourceFactory()

        AggregateRepository(SeriesAggregate).upsert(
            db,
            [
                self._row(source.id, ComputedBy.PROVIDER, sum=Decimal("8432")),
                self._row(source.id, ComputedBy.OPEN_WEARABLES, sum=Decimal("8100")),
            ],
        )

        assert {(row.computed_by, row.sum) for row in db.query(SeriesAggregate)} == {
            (ComputedBy.PROVIDER, Decimal("8432")),
            (ComputedBy.OPEN_WEARABLES, Decimal("8100")),
        }

    def test_rows_sharing_a_key_merge_their_statistics(self, db: Session) -> None:
        source = DataSourceFactory()

        AggregateRepository(SeriesAggregate).upsert(
            db,
            [
                self._row(source.id, ComputedBy.PROVIDER, min=Decimal("48")),
                self._row(source.id, ComputedBy.PROVIDER, max=Decimal("162")),
            ],
        )

        assert [(row.min, row.max) for row in db.query(SeriesAggregate)] == [(Decimal("48"), Decimal("162"))]

    def test_a_later_write_keeps_the_statistics_it_does_not_carry(self, db: Session) -> None:
        source = DataSourceFactory()
        repo = AggregateRepository(SeriesAggregate)

        repo.upsert(db, [self._row(source.id, ComputedBy.PROVIDER, min=Decimal("48"))])
        repo.upsert(db, [self._row(source.id, ComputedBy.PROVIDER, max=Decimal("162"))])

        assert [(row.min, row.max) for row in db.query(SeriesAggregate)] == [(Decimal("48"), Decimal("162"))]

    def test_a_write_past_postgres_bind_parameter_limit_lands_whole(self, db: Session) -> None:
        """5,000 rows of 14 columns would be 70,000 parameters in one statement; PostgreSQL takes 65,535."""
        source = DataSourceFactory()
        days = [DAY - timedelta(days=n) for n in range(5000)]

        written = AggregateRepository(SeriesAggregate).upsert(
            db, [self._row(source.id, ComputedBy.OPEN_WEARABLES, day, sum=Decimal(n)) for n, day in enumerate(days)]
        )

        assert written == db.query(SeriesAggregate).count() == 5000

    def test_insert_missing_counts_only_the_rows_it_added(self, db: Session) -> None:
        source = DataSourceFactory()
        repo = AggregateRepository(SeriesAggregate)
        repo.upsert(db, [self._row(source.id, ComputedBy.OPEN_WEARABLES, sum=Decimal("8000"))])

        inserted = repo.insert_missing(
            db,
            [
                self._row(source.id, ComputedBy.OPEN_WEARABLES, DAY - timedelta(days=n), sum=Decimal("1"))
                for n in range(3)
            ],
        )

        assert inserted == 2
        assert sorted(row.sum for row in db.query(SeriesAggregate)) == [Decimal("1"), Decimal("1"), Decimal("8000")]


class TestDayValuesMirroredFromSamples:
    def _sample(
        self, user_id: object, series_type: SeriesType, period: CalendarPeriod | None
    ) -> TimeSeriesSampleCreate:
        return TimeSeriesSampleCreate(
            user_id=user_id,
            source="garmin",
            recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc),
            value=Decimal("47.5"),
            series_type=series_type,
            period=period,
        )

    def test_a_day_value_lands_in_the_column_its_series_is_read_from(self, db: Session) -> None:
        user = UserFactory()
        period = CalendarPeriod.of_date(DAY, "+02:00")

        DataPointSeriesRepository(SeriesSample).bulk_create(db, [self._sample(user.id, SeriesType.vo2_max, period)])

        # A day value is not a sample any more: it lives in series_aggregate only.
        assert db.query(SeriesSample).count() == 0
        aggregate = db.query(SeriesAggregate).one()
        assert aggregate.data_source_id == db.query(DataSource).filter(DataSource.user_id == user.id).one().id
        assert (aggregate.period_start, aggregate.zone_offset) == (period.start, "+02:00")
        assert (aggregate.avg, aggregate.sum, aggregate.computed_by, aggregate.count) == (
            Decimal("47.5"),
            None,
            ComputedBy.PROVIDER,
            1,
        )

    def test_a_sample_without_a_period_writes_no_aggregate(self, db: Session) -> None:
        user = UserFactory()

        DataPointSeriesRepository(SeriesSample).bulk_create(db, [self._sample(user.id, SeriesType.steps, None)])

        assert db.query(SeriesAggregate).count() == 0

    def test_a_duplicate_single_create_still_mirrors_its_period(self, db: Session) -> None:
        source = DataSourceFactory()
        sample = TimeSeriesSampleCreate(
            user_id=source.user_id,
            source=source.source,
            recorded_at=datetime(2099, 1, 1, tzinfo=timezone.utc),
            value=Decimal("8432"),
            series_type=SeriesType.steps,
            period=CalendarPeriod.of_date(DAY),
        )
        repo = DataPointSeriesRepository(SeriesSample)

        repo.create(db, sample)
        repo.create(db, sample.model_copy(update={"id": uuid4(), "value": Decimal("8500")}))

        # A day value is not a sample any more; the second write refreshes the one day row.
        assert db.query(SeriesSample).count() == 0
        assert [row.sum for row in db.query(SeriesAggregate)] == [Decimal("8500")]

    def test_a_single_create_mirrors_its_period_too(self, db: Session) -> None:
        user = UserFactory()

        DataPointSeriesRepository(SeriesSample).create(
            db, self._sample(user.id, SeriesType.steps, CalendarPeriod.of_date(DAY))
        )

        assert [row.sum for row in db.query(SeriesAggregate)] == [Decimal("47.5")]


class TestSessionValuesMirrored:
    def test_a_session_value_lands_on_its_event_in_the_named_statistic(self, db: Session) -> None:
        source = DataSourceFactory()
        sleep = EventRecordFactory(category="sleep", data_source=source)
        sample = TimeSeriesSampleCreate(
            user_id=source.user_id,
            source="suunto",
            recorded_at=datetime(2099, 1, 1, 7, tzinfo=timezone.utc),
            value=Decimal("98"),
            series_type=SeriesType.oxygen_saturation,
            session=SessionValue(record_id=sleep.id, stat="max"),
        )

        DataPointSeriesRepository(SeriesSample).bulk_create(db, [sample])

        row = db.query(EventRecordAggregate).one()
        assert (row.record_id, row.series_type_definition_id) == (
            sleep.id,
            get_series_type_id(SeriesType.oxygen_saturation),
        )
        assert (row.max, row.avg, row.computed_by) == (Decimal("98"), None, ComputedBy.PROVIDER)

    def test_workout_statistics_are_mirrored_one_row_per_series(self, db: Session) -> None:
        workout = EventRecordFactory(category="workout")
        detail = EventRecordDetailCreate(
            record_id=workout.id,
            heart_rate_min=95,
            heart_rate_avg=Decimal("148"),
            heart_rate_max=181,
            energy_burned=Decimal("512"),
            energy_series=SeriesType.total_energy,
            distance=Decimal("10450"),
            total_elevation_gain=Decimal("120"),
        )

        EventRecordDetailRepository(EventRecordDetail).bulk_create(db, [detail])

        rows = {row.series_type_definition_id: row for row in db.query(EventRecordAggregate)}
        heart_rate = rows[get_series_type_id(SeriesType.heart_rate)]
        assert (heart_rate.min, heart_rate.avg, heart_rate.max) == (Decimal("95"), Decimal("148"), Decimal("181"))
        assert rows[get_series_type_id(SeriesType.distance)].sum == Decimal("10450")
        assert rows[get_series_type_id(SeriesType.elevation_gain)].sum == Decimal("120")
        assert rows[get_series_type_id(SeriesType.total_energy)].sum == Decimal("512")
        assert db.query(WorkoutDetails).one().energy_burned == Decimal("512")

    def test_a_sessions_extremes_in_one_write_keep_the_more_extreme(self, db: Session) -> None:
        workout = EventRecordFactory(category="workout")
        hr = get_series_type_id(SeriesType.heart_rate)
        rows = [
            {
                "record_id": workout.id,
                "series_type_definition_id": hr,
                "computed_by": ComputedBy.PROVIDER,
                "min": Decimal(min_),
                "max": Decimal(max_),
                "count": 1,
            }
            for min_, max_ in (("40", "150"), ("50", "140"))
        ]

        AggregateRepository(EventRecordAggregate).upsert(db, rows)

        row = db.query(EventRecordAggregate).one()
        assert (row.min, row.max) == (Decimal("40"), Decimal("150"))

    def test_a_sessions_extremes_add_up_across_writes(self, db: Session) -> None:
        """A night's lowest heart rate reported per segment, a workout's max cadence next to its mean."""
        workout = EventRecordFactory(category="workout")
        repo = AggregateRepository(EventRecordAggregate)
        row = {
            "record_id": workout.id,
            "series_type_definition_id": get_series_type_id(SeriesType.heart_rate),
            "computed_by": ComputedBy.PROVIDER,
            "count": 1,
        }

        repo.upsert(db, [row | {"min": Decimal("50"), "max": Decimal("170"), "avg": Decimal("120")}])
        repo.upsert(db, [row | {"min": Decimal("55"), "max": Decimal("180"), "avg": Decimal("130")}])

        stored = db.query(EventRecordAggregate).one()
        assert (stored.min, stored.max, stored.avg) == (Decimal("50"), Decimal("180"), Decimal("130"))

    def test_a_session_value_whose_record_is_gone_is_kept_as_a_sample(self, db: Session) -> None:
        """A sleep merged away between the lookup and the write must not fail the whole batch, nor lose the
        value: with no record to sit on, it is stored as the sample it was before the aggregate tables."""
        source = DataSourceFactory()
        sample = TimeSeriesSampleCreate(
            user_id=source.user_id,
            source="oura",
            recorded_at=datetime(2099, 1, 1, 7, tzinfo=timezone.utc),
            value=Decimal("48"),
            series_type=SeriesType.resting_heart_rate,
            session=SessionValue(record_id=uuid4()),
        )

        DataPointSeriesRepository(SeriesSample).bulk_create(db, [sample])

        assert ([s.value for s in db.query(SeriesSample)], db.query(EventRecordAggregate).count()) == ([48], 0)

    def test_a_detail_written_twice_keeps_both_writes_statistics(self, db: Session) -> None:
        """The second create() returns the stored detail and still merges its statistics into the session row."""
        workout = EventRecordFactory(category="workout")
        repo = EventRecordDetailRepository(EventRecordDetail)

        repo.create(db, EventRecordDetailCreate(record_id=workout.id, average_cadence=Decimal("82")))
        repo.create(db, EventRecordDetailCreate(record_id=workout.id, heart_rate_max=181))

        rows = {row.series_type_definition_id: row for row in db.query(EventRecordAggregate)}
        assert rows[get_series_type_id(SeriesType.cadence)].avg == Decimal("82")
        assert rows[get_series_type_id(SeriesType.heart_rate)].max == Decimal("181")

    def test_workout_energy_without_a_known_series_is_not_mirrored(self, db: Session) -> None:
        workout = EventRecordFactory(category="workout")
        detail = EventRecordDetailCreate(record_id=workout.id, energy_burned=Decimal("512"))

        EventRecordDetailRepository(EventRecordDetail).bulk_create(db, [detail])

        assert db.query(EventRecordAggregate).count() == 0
        assert db.query(WorkoutDetails).one().energy_burned == Decimal("512")


class TestRollupQueue:
    def test_a_write_queues_the_local_day_of_each_sample_once_committed(self, db: Session) -> None:
        user = UserFactory()
        late_evening = TimeSeriesSampleCreate(
            user_id=user.id,
            source="garmin",
            recorded_at=datetime(2099, 1, 1, 23, 30, tzinfo=timezone.utc),
            zone_offset="+02:00",
            value=Decimal("70"),
            series_type=SeriesType.heart_rate,
        )

        DataPointSeriesRepository(SeriesSample).bulk_create(db, [late_evening])
        assert get_redis_client().zcard(DIRTY_DAYS_KEY) == 0
        db.commit()

        source_id = db.query(SeriesSample).one().data_source_id
        assert pop_dirty_days(10) == [(source_id, date(2099, 1, 2))]

    @pytest.mark.parametrize(
        ("hours", "days"),
        [(8, {date(2099, 1, 1), date(2099, 1, 2)}), (28 * 24, {date(2099, 1, 1), date(2099, 1, 29)})],
    )
    def test_an_event_queues_the_local_days_it_starts_and_ends_on(
        self, db: Session, hours: int, days: set[date]
    ) -> None:
        source = DataSourceFactory()
        creator = EventRecordCreate(
            id=uuid4(),
            user_id=source.user_id,
            source=source.source,
            category="sleep",
            type="sleep",
            source_name="Apple Watch",
            duration_seconds=hours * 3600,
            start_datetime=datetime(2099, 1, 1, 22, tzinfo=timezone.utc),
            end_datetime=datetime(2099, 1, 1, 22, tzinfo=timezone.utc) + timedelta(hours=hours),
            zone_offset="+00:00",
            device_model=source.device_model,
        )

        EventRecordRepository(EventRecord).create(db, creator)

        assert {day for _, day in pop_dirty_days(100)} == days


class TestDirtyDaysNewestFirst:
    def test_a_run_takes_the_newest_days_first(self) -> None:
        source = uuid4()
        requeue_dirty_days([(source, DAY + timedelta(days=n)) for n in (3, 0, 9, 5)])

        assert [day for _, day in pop_dirty_days(2)] == [DAY + timedelta(days=9), DAY + timedelta(days=5)]
        assert sorted(day for _, day in pop_dirty_days(10)) == [DAY, DAY + timedelta(days=3)]


class TestQueuedDaysOfASource:
    """What a read asks: which of its sources' days the rollup has not caught up with."""

    def test_a_committed_write_names_its_day_for_its_source(self, db: Session) -> None:
        user = UserFactory()
        sample = TimeSeriesSampleCreate(
            user_id=user.id,
            source="garmin",
            recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc),
            value=Decimal("70"),
            series_type=SeriesType.heart_rate,
        )
        DataPointSeriesRepository(SeriesSample).bulk_create(db, [sample])
        db.commit()
        source_id = db.query(SeriesSample).one().data_source_id

        assert queued_days([source_id], date(2099, 1, 1), date(2099, 1, 1)).days == {source_id: {date(2099, 1, 1)}}

    def test_only_the_days_in_range_of_the_asked_sources(self) -> None:
        mine, other = uuid4(), uuid4()
        requeue_dirty_days([(mine, DAY), (mine, DAY + timedelta(days=5)), (other, DAY)])

        assert queued_days([mine], DAY, DAY + timedelta(days=1)).days == {mine: {DAY}}

    def test_a_day_a_run_took_stays_named_until_it_finishes(self) -> None:
        source = uuid4()
        requeue_dirty_days([(source, DAY)])
        taken = pop_dirty_days(10)
        assert queued_days([source], DAY, DAY).days == {source: {DAY}}

        finish_dirty_days(taken)

        assert (queued_days([source], DAY, DAY).days, get_redis_client().scard(QUEUED_SOURCES_KEY)) == ({}, 0)

    def test_a_day_written_again_during_its_run_stays_named(self) -> None:
        source = uuid4()
        requeue_dirty_days([(source, DAY)])
        taken = pop_dirty_days(10)
        requeue_dirty_days([(source, DAY)])  # a write landing while the run rolls the day up

        finish_dirty_days(taken)

        assert queued_days([source], DAY, DAY).days == {source: {DAY}}

    def test_dropping_the_queue_drops_every_source_days(self) -> None:
        source = uuid4()
        requeue_dirty_days([(source, DAY)])

        clear_dirty_days()

        assert queued_days([source], DAY, DAY).days == {}

    def test_days_retention_emptied_are_not_stale(self) -> None:
        source = uuid4()
        requeue_dirty_days([(source, DAY), (source, DAY + timedelta(days=2))])
        mark_source_deleted_before(source, DAY + timedelta(days=1))

        queued = queued_days([source], DAY, DAY + timedelta(days=2))

        assert (queued.of(source), queued.of(source, frozen_before=DAY + timedelta(days=3))) == (
            {DAY + timedelta(days=2)},
            set(),
        )


class TestDirtyDaysSurviveAKill:
    def test_days_a_dead_run_took_come_back_on_the_next_run(self, db: Session) -> None:
        source_id = uuid4()
        requeue_dirty_days([(source_id, DAY), (source_id, DAY + timedelta(days=1))])
        taken = pop_dirty_days(10)
        # The run dies here: nothing finishes the days, the queue itself is empty.
        assert (len(taken), pop_dirty_days(10)) == (2, [])

        assert recover_dirty_days() == 2
        assert sorted(day for _, day in pop_dirty_days(10)) == [DAY, DAY + timedelta(days=1)]


class TestSampleDayQueries:
    @staticmethod
    def _canonical(rows: Iterable[Iterable[object]]) -> list[tuple[object, ...]]:
        return sorted((tuple(row) for row in rows), key=repr)

    @staticmethod
    def _sample(
        source: object,
        series_type: SeriesTypeDefinition,
        at: datetime,
        value: str,
        zone_offset: str | None = None,
    ) -> None:
        DataPointSeriesFactory(
            data_source=source,
            series_type=series_type,
            recorded_at=at,
            value=Decimal(value),
            zone_offset=zone_offset,
        )

    def _seed_days(self) -> tuple[list[tuple[int, UUID]], date, date]:
        source = DataSourceFactory()
        other = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        utc = timezone.utc

        # These rows cross local-day boundaries in both directions, include a null offset,
        # and leave boundary days inside the broad UTC scan but outside the requested days.
        rows = [
            (source, heart_rate, datetime(2098, 12, 31, 23, 30, tzinfo=utc), "50", "+02:00"),
            (source, heart_rate, datetime(2099, 1, 1, 12, tzinfo=utc), "90", "+02:00"),
            (source, heart_rate, datetime(2099, 1, 1, 10, 1, tzinfo=utc), "999", "+02:00"),
            (source, heart_rate, datetime(2099, 1, 2, 2, tzinfo=utc), "65", "-05:00"),
            (source, heart_rate, datetime(2099, 1, 1, 22, 30, tzinfo=utc), "60", "+02:00"),
            (source, heart_rate, datetime(2099, 1, 2, 12, tzinfo=utc), "75", "-05:00"),
            (source, heart_rate, datetime(2099, 1, 2, 23, 30, tzinfo=utc), "70", "+02:00"),
            (source, heart_rate, datetime(2099, 1, 3, 12, tzinfo=utc), "85", None),
            (source, heart_rate, datetime(2099, 1, 3, 23, 30, tzinfo=utc), "95", "+02:00"),
            (source, steps, datetime(2099, 1, 1, 10, tzinfo=utc), "100", None),
            (source, steps, datetime(2099, 1, 1, 11, tzinfo=utc), "200", None),
            (source, steps, datetime(2099, 1, 3, 10, tzinfo=utc), "300", None),
            (other, heart_rate, datetime(2099, 1, 1, 8, tzinfo=utc), "55", None),
            (other, heart_rate, datetime(2099, 1, 2, 8, tzinfo=utc), "65", None),
            (other, heart_rate, datetime(2099, 1, 4, 8, tzinfo=utc), "75", None),
        ]
        for row_source, row_type, at, value, offset in rows:
            self._sample(row_source, row_type, at, value, offset)
        pairs = [(heart_rate.id, source.id), (steps.id, source.id), (heart_rate.id, other.id)]
        return pairs, DAY, DAY + timedelta(days=2)

    def test_sample_days_match_the_legacy_grouped_max_query(self, db: Session) -> None:
        pairs, first_day, last_day = self._seed_days()
        params = _pair_params(pairs, first_day, last_day)

        rewritten = db.execute(_SAMPLE_DAYS, _missing_day_params(pairs, first_day, last_day, {})).all()
        legacy = db.execute(_LEGACY_SAMPLE_DAYS, params).all()

        assert len(rewritten) == 7
        assert self._canonical(rewritten) == self._canonical(legacy)

    def test_missing_runs_match_full_scan_in_day_and_pair_order(self, db: Session, mocker: MockerFixture) -> None:
        user = UserFactory()
        watch = DataSourceFactory(user=user)
        empty = DataSourceFactory(user=user)
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        days = [DAY + timedelta(days=i) for i in range(10)]
        db.execute(
            text("""
                INSERT INTO series_sample (data_source_id, series_type_definition_id, recorded_at, value, zone_offset)
                SELECT :source, :heart_rate, :start + i * interval '1 minute', 60 + i % 45, '+02:00'
                FROM generate_series(0, 14399) AS i
            """),
            {"source": watch.id, "heart_rate": heart_rate.id, "start": CalendarPeriod.of_date(DAY, "+02:00").start},
        )
        SeriesRollupRepository().roll_up(db, watch.id, days[2:4])
        provider_day(db, watch, SeriesType.heart_rate, days[5], avg=Decimal("123"))
        # Steps on a held heart-rate day and a tied day, including a sample beyond the last UTC day.
        for index in (2, 4, 9):
            at = CalendarPeriod.of_date(days[index], "-05:00").end - timedelta(minutes=1)
            self._sample(watch, steps, at, "42", "-05:00")

        repo = SeriesAggregateRepository()
        types = [SeriesType.heart_rate, SeriesType.steps]
        params = TimeSeriesQueryParams()
        pairs = repo._pairs(db, user.id, params, types, None)
        first, last = days[0], days[-1]
        stored = repo.get_day_rows(db, user.id, params, types, first, last)
        held = {(row.data_source_id, row.series_type_definition_id, day) for row, day in stored}
        assert len(held) == 3
        samples = db.execute(_FULL_SAMPLE_DAYS, _pair_params(pairs, first, last))
        missing = [
            (_sample_day(s), s.day)
            for s in samples
            if (s.data_source_id, s.series_type_definition_id, s.day) not in held
        ]
        expected = sorted([*stored, *missing], key=lambda item: item[1])
        execute = mocker.spy(db, "execute")
        actual = repo.day_rows_or_samples(db, user.id, types, first, last, from_samples=True)

        assert actual == expected
        assert len(actual) == 13
        (scan,) = [call.args[1] for call in execute.call_args_list if call.args[0] is _SAMPLE_DAYS]
        runs = list(zip(scan["source_ids"], scan["type_ids"], scan["first_day"], scan["last_day"], strict=True))
        assert [(start, end) for source, kind, start, end in runs if (source, kind) == (watch.id, heart_rate.id)] == [
            (days[0], days[1]),
            (days[4], days[4]),
            (days[6], days[9]),
        ]
        assert (empty.id, heart_rate.id, first, last) in runs

    def test_fully_held_range_skips_samples(self, db: Session, mocker: MockerFixture) -> None:
        source = DataSourceFactory()
        last = DAY + timedelta(days=1)
        for day in (DAY, last):
            provider_day(db, source, SeriesType.heart_rate, day, avg=Decimal("75"))
        execute = mocker.spy(db, "execute")
        rows = SeriesAggregateRepository().day_rows_or_samples(
            db, source.user_id, [SeriesType.heart_rate], DAY, last, from_samples=True
        )
        assert [day for _, day in rows] == [DAY, last]
        assert all("series_sample" not in str(call.args[0]) for call in execute.call_args_list)

    def test_sample_days_of_match_the_legacy_grouped_max_query(self, db: Session) -> None:
        pairs, first_day, last_day = self._seed_days()
        days = [first_day, last_day]
        params = {**_pair_params(pairs, days[0], days[-1]), "days": days}

        rewritten = db.execute(_SAMPLE_DAYS_OF, params).all()
        legacy = db.execute(_LEGACY_SAMPLE_DAYS_OF, params).all()

        assert len(rewritten) == 5
        assert self._canonical(rewritten) == self._canonical(legacy)

    def test_sample_days_of_keeps_the_legacy_day_range_bound(self, db: Session) -> None:
        pairs, first_day, last_day = self._seed_days()
        days = [first_day, last_day, last_day + timedelta(days=1)]
        params = {**_pair_params(pairs, first_day, last_day), "days": days}

        rewritten = db.execute(_SAMPLE_DAYS_OF, params).all()
        legacy = db.execute(_LEGACY_SAMPLE_DAYS_OF, params).all()

        assert len(rewritten) == 5
        assert self._canonical(rewritten) == self._canonical(legacy)


class TestSeriesRollup:
    def _sample(
        self, source: object, series_type: SeriesTypeDefinition, at: datetime, value: str, **fields: object
    ) -> None:
        DataPointSeriesFactory(mapping=source, series_type=series_type, recorded_at=at, value=Decimal(value), **fields)

    def _day_rows(self, db: Session) -> dict[int, SeriesAggregate]:
        return {
            row.series_type_definition_id: row
            for row in db.query(SeriesAggregate).filter(SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES)
        }

    def test_a_day_is_rolled_up_from_its_samples_at_their_local_offset(self, db: Session) -> None:
        source = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        self._sample(
            source, heart_rate, datetime(2098, 12, 31, 23, 30, tzinfo=timezone.utc), "50", zone_offset="+02:00"
        )
        self._sample(source, heart_rate, datetime(2099, 1, 1, 12, tzinfo=timezone.utc), "90", zone_offset="+02:00")
        self._sample(source, heart_rate, datetime(2099, 1, 1, 22, 30, tzinfo=timezone.utc), "60", zone_offset="+02:00")
        self._sample(source, steps, datetime(2099, 1, 1, 10, tzinfo=timezone.utc), "300", zone_offset="+02:00")
        self._sample(source, steps, datetime(2099, 1, 1, 11, tzinfo=timezone.utc), "500", zone_offset="+02:00")

        SeriesRollupRepository().roll_up(db, source.id, [DAY])

        rows = self._day_rows(db)
        hr, step = rows[heart_rate.id], rows[steps.id]
        # 23:30 UTC on Dec 31 is 01:30 on Jan 1 at +02:00; 22:30 UTC on Jan 1 is already Jan 2.
        assert (hr.min, hr.max, hr.last, hr.count, hr.sum) == (Decimal("50"), Decimal("90"), Decimal("90"), 2, None)
        assert (hr.period_start, hr.zone_offset) == (CalendarPeriod.of_date(DAY, "+02:00").start, "+02:00")
        assert (step.sum, step.count) == (Decimal("800"), 2)

    def test_a_day_rolled_up_again_recomputes_the_series_with_samples_and_keeps_the_rest(self, db: Session) -> None:
        source = DataSourceFactory()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        self._sample(source, steps, datetime(2099, 1, 1, 10, tzinfo=timezone.utc), "300")
        self._sample(source, heart_rate, datetime(2099, 1, 1, 9, tzinfo=timezone.utc), "60")
        repo = SeriesRollupRepository()
        repo.roll_up(db, source.id, [DAY])
        # Retention deleted the day before its rows were frozen; one heart-rate sample arrives late.
        db.query(SeriesSample).delete()
        self._sample(source, heart_rate, datetime(2099, 1, 1, 9, tzinfo=timezone.utc), "80")

        repo.roll_up(db, source.id, [DAY])

        rows = self._day_rows(db)
        assert (rows[steps.id].sum, rows[heart_rate.id].avg, rows[heart_rate.id].count) == (
            Decimal("300"),
            Decimal("80"),
            1,
        )

    def test_a_session_rolled_up_again_recomputes_only_the_series_with_samples(self, db: Session) -> None:
        source = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        start = datetime(2099, 1, 1, 10, tzinfo=timezone.utc)
        EventRecordFactory(data_source=source, start_datetime=start, duration_seconds=1800)
        self._sample(source, heart_rate, start + timedelta(minutes=5), "120")
        self._sample(source, heart_rate, start + timedelta(minutes=25), "160")
        self._sample(source, steps, start + timedelta(minutes=10), "40")
        repo = SeriesRollupRepository()
        repo.roll_up(db, source.id, [DAY])
        db.query(SeriesSample).filter(SeriesSample.value == Decimal("160")).delete()
        db.query(SeriesSample).filter(SeriesSample.series_type_definition_id == steps.id).delete()

        repo.roll_up(db, source.id, [DAY])

        rows = {row.series_type_definition_id: row for row in db.query(EventRecordAggregate)}
        assert (rows[heart_rate.id].max, rows[heart_rate.id].count, rows[steps.id].sum) == (
            Decimal("120"),
            1,
            Decimal("40"),
        )

    def test_a_workout_gets_its_own_statistics_from_the_samples_inside_it(self, db: Session) -> None:
        source = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        start = datetime(2099, 1, 1, 10, tzinfo=timezone.utc)
        workout = EventRecordFactory(data_source=source, start_datetime=start, duration_seconds=1800)
        self._sample(source, heart_rate, start + timedelta(minutes=5), "120")
        self._sample(source, heart_rate, start + timedelta(minutes=25), "160")
        self._sample(source, heart_rate, start + timedelta(hours=2), "70")

        SeriesRollupRepository().roll_up(db, source.id, [DAY])

        row = db.query(EventRecordAggregate).one()
        assert (row.record_id, row.computed_by) == (workout.id, ComputedBy.OPEN_WEARABLES)
        assert (row.avg, row.min, row.max, row.count) == (Decimal("140"), Decimal("120"), Decimal("160"), 2)

    def test_a_day_whose_samples_are_gone_only_gains_the_rows_it_lacks(self, db: Session) -> None:
        source = DataSourceFactory()
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        self._sample(source, steps, datetime(2099, 1, 1, 10, tzinfo=timezone.utc), "300")
        repo = SeriesRollupRepository()
        repo.roll_up(db, source.id, [DAY])
        # Retention deleted the day; one heart-rate sample arrives late.
        db.query(SeriesSample).delete()
        self._sample(
            source,
            SeriesTypeDefinitionFactory.get_or_create_heart_rate(),
            datetime(2099, 1, 1, 9, tzinfo=timezone.utc),
            "60",
        )

        repo.roll_up(db, source.id, [DAY], frozen_before=DAY + timedelta(days=1))

        rows = self._day_rows(db)
        assert (rows[steps.id].sum, rows[get_series_type_id(SeriesType.heart_rate)].avg) == (
            Decimal("300"),
            Decimal("60"),
        )

    def test_a_session_started_on_a_deleted_day_keeps_its_rows(self, db: Session) -> None:
        source = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        start = datetime(2098, 12, 31, 22, tzinfo=timezone.utc)
        EventRecordFactory(data_source=source, start_datetime=start, duration_seconds=4 * 3600)
        self._sample(source, heart_rate, start + timedelta(hours=1), "120")
        repo = SeriesRollupRepository()
        repo.roll_up(db, source.id, [start.date()])
        # Retention deleted Dec 31; the next day's rollup still reaches the workout through its 14-hour window.
        db.query(SeriesSample).delete()
        self._sample(source, heart_rate, datetime(2099, 1, 1, 12, tzinfo=timezone.utc), "70")

        repo.roll_up(db, source.id, [DAY], frozen_before=DAY)

        assert [row.avg for row in db.query(EventRecordAggregate)] == [Decimal("120")]


class TestRollupRuns:
    def test_contiguous_days_are_scanned_a_month_at_a_time(self) -> None:
        days = [date(2099, 1, 1) + timedelta(days=n) for n in range(70)]

        runs = list(_runs(days))

        assert [len(run) for run in runs] == [31, 31, 8]
        assert runs[0][-1] + timedelta(days=1) == runs[1][0]

    def test_a_gap_over_a_week_starts_a_new_scan(self) -> None:
        assert list(_runs([date(2099, 1, 1), date(2099, 1, 5), date(2099, 1, 20)])) == [
            [date(2099, 1, 1), date(2099, 1, 5)],
            [date(2099, 1, 20)],
        ]


class TestDailyLifecycleJob:
    def _settings(
        self, db: Session, rollup_enabled: bool, delete_after_days: int | None, backfilled: bool = True
    ) -> None:
        setting = db.get(ArchivalSetting, 1) or ArchivalSetting(id=1)
        setting.rollup_enabled, setting.delete_after_days = rollup_enabled, delete_after_days
        db.add(setting)
        db.flush()
        if backfilled:
            for step in aggregate_backfill_service.steps(db):
                DataMigrationRepository().mark_completed(db, f"{BACKFILL_MIGRATION}:{step.name}")
        db.commit()

    def test_retention_deletes_the_legacy_archives_old_days_too(self, db: Session) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        source = DataSourceFactory()
        heart_rate = get_series_type_id(SeriesType.heart_rate)
        for days_ago in (60, 10):
            db.add(
                DataPointSeriesArchive(
                    id=uuid4(),
                    data_source_id=source.id,
                    series_type_definition_id=heart_rate,
                    bucket_start_at=datetime.combine(
                        date.today() - timedelta(days=days_ago), datetime.min.time(), timezone.utc
                    ),
                    aggregation_type=AggregationMethod.AVG,
                    value=Decimal("62"),
                    sample_count=1440,
                )
            )
        db.commit()

        summary = archival_service.run_daily_archival(db)

        kept = [row.bucket_start_at.date() for row in db.query(DataPointSeriesArchive)]
        assert (summary["deleted_archive_rows"], kept) == (1, [date.today() - timedelta(days=10)])

    def test_a_backfill_step_added_later_keeps_retention_waiting(self, db: Session) -> None:
        """The overall marker of an earlier release is not enough: a step it did not have must run first."""
        self._settings(db, rollup_enabled=False, delete_after_days=30, backfilled=False)
        DataMigrationRepository().mark_completed(db, BACKFILL_MIGRATION)
        DataPointSeriesFactory(recorded_at=datetime.now(timezone.utc) - timedelta(days=60))

        assert (
            aggregate_backfill_service.is_done(db),
            archival_service.run_daily_archival(db)["deleted_live_rows"],
        ) == (
            False,
            0,
        )

    def test_retention_waits_until_the_backfill_is_done(self, db: Session) -> None:
        self._settings(db, rollup_enabled=False, delete_after_days=30, backfilled=False)
        DataPointSeriesFactory(recorded_at=datetime.now(timezone.utc) - timedelta(days=60))

        assert archival_service.run_daily_archival(db)["deleted_live_rows"] == 0
        assert db.query(SeriesSample).count() == 1

    def test_the_job_rolls_up_queued_days(self, db: Session) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        source = DataSourceFactory()
        DataPointSeriesFactory(mapping=source, recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        requeue_dirty_days([(source.id, DAY)])

        summary = archival_service.run_daily_archival(db)

        assert summary["rolled_up_days"] == 1
        assert db.query(SeriesAggregate).filter(SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES).count() == 1
        assert pop_dirty_days(10) == []

    @pytest.mark.parametrize(("provider", "locked"), [(ProviderName.APPLE, True), (ProviderName.GARMIN, False)])
    def test_an_sdk_sources_days_roll_up_under_the_replacement_lock(
        self, db: Session, provider: ProviderName, locked: bool
    ) -> None:
        """An SDK batch replacing a day meanwhile would otherwise get the summary of its deleted samples back."""
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        source = DataSourceFactory(provider=provider)
        DataPointSeriesFactory(mapping=source, recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        requeue_dirty_days([(source.id, DAY)])

        with patch.object(DataSourceRepository, "lock_users", autospec=True) as lock:
            archival_service.roll_up_queued_days(db)

        assert lock.call_args_list == ([call(db, provider, {source.user_id})] if locked else [])

    def test_a_finished_run_leaves_nothing_in_progress(self, db: Session) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        source = DataSourceFactory()
        DataPointSeriesFactory(mapping=source, recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        requeue_dirty_days([(source.id, DAY)])

        archival_service.run_daily_archival(db)

        assert (get_redis_client().scard(IN_PROGRESS_KEY), pop_dirty_days(10)) == (0, [])

    def test_with_rollup_off_the_queue_is_dropped(self, db: Session) -> None:
        self._settings(db, rollup_enabled=False, delete_after_days=None)
        requeue_dirty_days([(str(uuid4()), DAY)])

        archival_service.run_daily_archival(db)

        assert db.query(SeriesAggregate).count() == 0
        assert pop_dirty_days(10) == []

    def test_retention_rolls_old_days_up_before_deleting_them_whole(self, db: Session) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        source = DataSourceFactory()
        cutoff = date.today() - timedelta(days=30)
        old = datetime.combine(cutoff - timedelta(days=2), datetime.min.time(), timezone.utc) + timedelta(hours=12)
        # Local day = the cutoff at +02:00, though its UTC date is the day before: it stays.
        kept = datetime.combine(cutoff, datetime.min.time(), timezone.utc) - timedelta(hours=1)
        DataPointSeriesFactory(mapping=source, recorded_at=old, zone_offset="+02:00")
        DataPointSeriesFactory(mapping=source, recorded_at=kept, zone_offset="+02:00")

        summary = archival_service.run_daily_archival(db)

        assert summary["deleted_live_rows"] == 1
        assert [sample.recorded_at for sample in db.query(SeriesSample)] == [kept]
        day_row = db.query(SeriesAggregate).filter(SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES).one()
        assert day_row.period_start == CalendarPeriod.of_date(cutoff - timedelta(days=2), "+02:00").start
        assert db.get(ArchivalSetting, 1).deleted_before == cutoff

    def test_a_late_sample_on_a_deleted_day_does_not_wipe_its_rows(self, db: Session) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        cutoff = date.today() - timedelta(days=30)
        source = DataSourceFactory()
        old_day = cutoff - timedelta(days=10)
        steps = SeriesTypeDefinitionFactory.get_or_create_steps()
        DataPointSeriesFactory(
            mapping=source, series_type=steps, recorded_at=datetime.combine(old_day, datetime.min.time(), timezone.utc)
        )
        archival_service.run_daily_archival(db)
        # The day is deleted and frozen; a heart-rate reading for it arrives late.
        DataPointSeriesFactory(
            mapping=source,
            series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate(),
            recorded_at=datetime.combine(old_day, datetime.min.time(), timezone.utc) + timedelta(hours=9),
        )

        archival_service.run_daily_archival(db)

        ours = db.query(SeriesAggregate).filter(SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES)
        assert {row.series_type_definition_id for row in ours} == {steps.id, get_series_type_id(SeriesType.heart_rate)}
        assert db.query(SeriesSample).count() == 0

    def test_one_failing_source_does_not_hold_the_queue(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        good, bad = DataSourceFactory(), DataSourceFactory()
        DataPointSeriesFactory(mapping=good, recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        requeue_dirty_days([(good.id, DAY), (bad.id, DAY)])
        # The failed batch is rolled back; committed first, the fixtures survive it as real data would.
        db.commit()
        roll_up = archival_service.rollup_repo.roll_up

        def failing(db_session: Session, source_id: object, *args: object, **kwargs: object) -> int:
            if source_id == bad.id:
                raise RuntimeError("bad offset")
            return roll_up(db_session, source_id, *args, **kwargs)

        monkeypatch.setattr(archival_service.rollup_repo, "roll_up", failing)

        summary = archival_service.run_daily_archival(db)

        assert summary["rolled_up_days"] == 1
        assert db.query(SeriesAggregate).filter(SeriesAggregate.data_source_id == good.id).count() == 1
        # The bad source's day is off the queue, held for a later run.
        assert (pop_dirty_days(10), get_redis_client().scard(IN_PROGRESS_KEY)) == ([], 0)
        assert get_redis_client().zrange(HELD_DAYS_KEY, 0, -1) == [f"{bad.id}:{DAY}"]

    def test_retention_deletes_whole_days_a_few_at_a_time(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "DELETE_DAYS_PER_BATCH", 1)
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        source = DataSourceFactory()
        cutoff = date.today() - timedelta(days=30)
        for days_ago in (3, 2, 1):
            for hour in (6, 18):
                DataPointSeriesFactory(
                    mapping=source,
                    recorded_at=datetime.combine(cutoff - timedelta(days=days_ago), datetime.min.time(), timezone.utc)
                    + timedelta(hours=hour),
                )

        summary = archival_service.run_daily_archival(db)

        assert summary["deleted_live_rows"] == 6
        assert db.query(SeriesSample).count() == 0
        assert db.query(SeriesAggregate).filter(SeriesAggregate.computed_by == ComputedBy.OPEN_WEARABLES).count() == 3

    def test_a_session_across_two_retention_batches_keeps_all_its_samples(
        self, db: Session, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The second batch rolls up what is left of a sleep that began in the first: it must not overwrite the
        sleep's rows with its second half."""
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "DELETE_DAYS_PER_BATCH", 1)
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        source = DataSourceFactory()
        night = date.today() - timedelta(days=40)
        start = datetime.combine(night, datetime.min.time(), timezone.utc) + timedelta(hours=22)
        sleep = EventRecordFactory(data_source=source, start_datetime=start, duration_seconds=8 * 3600)
        for hours, value in ((1, "50"), (5, "70")):
            DataPointSeriesFactory(mapping=source, recorded_at=start + timedelta(hours=hours), value=Decimal(value))

        archival_service.run_daily_archival(db)

        row = db.query(EventRecordAggregate).filter(EventRecordAggregate.record_id == sleep.id).one()
        assert (row.avg, row.count, db.query(SeriesSample).count()) == (Decimal("60"), 2, 0)

    def test_one_failing_source_does_not_hold_retention(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        good, bad = DataSourceFactory(), DataSourceFactory()
        old = datetime.now(timezone.utc) - timedelta(days=60)
        for source in (good, bad):
            DataPointSeriesFactory(mapping=source, recorded_at=old)
        db.commit()
        roll_up = archival_service.rollup_repo.roll_up

        def failing(db_session: Session, source_id: object, *args: object, **kwargs: object) -> int:
            if source_id == bad.id:
                raise RuntimeError("bad offset")
            return roll_up(db_session, source_id, *args, **kwargs)

        monkeypatch.setattr(archival_service.rollup_repo, "roll_up", failing)

        archival_service.run_daily_archival(db)

        assert [sample.data_source_id for sample in db.query(SeriesSample)] == [bad.id]
        # Not every old day is gone, so none is frozen yet.
        assert db.get(ArchivalSetting, 1).deleted_before is None

    def test_retention_goes_through_every_source_page(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "RETENTION_SOURCES_PER_QUERY", 1)
        self._settings(db, rollup_enabled=False, delete_after_days=30)
        for _ in range(3):
            DataPointSeriesFactory(
                mapping=DataSourceFactory(), recorded_at=datetime.now(timezone.utc) - timedelta(days=60)
            )

        summary = archival_service.run_daily_archival(db)

        assert (summary["deleted_live_rows"], db.query(SeriesSample).count()) == (3, 0)
        assert db.get(ArchivalSetting, 1).deleted_before == date.today() - timedelta(days=30)

    def test_a_run_past_its_soft_time_limit_puts_its_batch_back(
        self, db: Session, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        source = DataSourceFactory()
        requeue_dirty_days([(source.id, DAY)])

        def killed(*args: object, **kwargs: object) -> int:
            raise SoftTimeLimitExceeded()

        monkeypatch.setattr(archival_service.rollup_repo, "roll_up", killed)

        with pytest.raises(SoftTimeLimitExceeded):
            archival_service.run_daily_archival(db)

        assert (get_redis_client().scard(IN_PROGRESS_KEY), pop_dirty_days(10)) == (0, [(source.id, DAY)])

    def test_a_run_out_of_time_puts_back_the_days_it_did_not_reach(
        self, db: Session, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "ROLLUP_DAYS_PER_COMMIT", 1)
        self._settings(db, rollup_enabled=True, delete_after_days=None)
        source = DataSourceFactory()
        days = [DAY, DAY + timedelta(days=1), DAY + timedelta(days=2)]
        requeue_dirty_days([(source.id, day) for day in days])
        roll_up = archival_service.rollup_repo.roll_up
        later = _ARCHIVAL_SERVICE.time.monotonic() + 10_000

        def one_day_then_out_of_time(*args: object, **kwargs: object) -> int:
            monkeypatch.setattr(_ARCHIVAL_SERVICE.time, "monotonic", lambda: later)
            return roll_up(*args, **kwargs)

        monkeypatch.setattr(archival_service.rollup_repo, "roll_up", one_day_then_out_of_time)

        summary = archival_service.run_daily_archival(db)

        assert (summary["rolled_up_days"], get_redis_client().scard(IN_PROGRESS_KEY)) == (1, 0)
        assert sorted(day for _, day in pop_dirty_days(10)) == days[1:]

    def test_a_late_sample_on_a_day_an_unfinished_run_deleted_keeps_its_rows(
        self, db: Session, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The run stops after deleting day X, before deleted_before moves; a heart-rate sample for X arrives
        late. The next run must not recompute X's heart-rate row from that one sample."""
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "DELETE_DAYS_PER_BATCH", 1)
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        source = DataSourceFactory()
        heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
        day = date.today() - timedelta(days=40)
        noon = datetime.combine(day, datetime.min.time(), timezone.utc) + timedelta(hours=12)
        DataPointSeriesFactory(mapping=source, series_type=heart_rate, recorded_at=noon, value=Decimal("60"))
        DataPointSeriesFactory(mapping=source, series_type=heart_rate, recorded_at=noon + timedelta(days=5))
        db.commit()
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "MAX_ROWS_PER_RUN", 1)
        archival_service.run_daily_archival(db)
        assert db.get(ArchivalSetting, 1).deleted_before is None
        DataPointSeriesFactory(
            mapping=source, series_type=heart_rate, recorded_at=noon + timedelta(hours=1), value=Decimal("90")
        )
        db.commit()
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "MAX_ROWS_PER_RUN", 500_000)

        archival_service.run_daily_archival(db)

        row = db.query(SeriesAggregate).filter(SeriesAggregate.period_start == CalendarPeriod.of_date(day).start).one()
        assert (row.avg, db.get(ArchivalSetting, 1).deleted_before) == (
            Decimal("60"),
            date.today() - timedelta(days=30),
        )
        assert get_redis_client().exists(DELETED_BEFORE_KEY) == 0

    def test_a_failing_queue_does_not_hold_retention_back(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        self._settings(db, rollup_enabled=True, delete_after_days=30)
        DataPointSeriesFactory(recorded_at=datetime.now(timezone.utc) - timedelta(days=60))
        db.commit()

        def broken(*args: object, **kwargs: object) -> int:
            raise RuntimeError("redis down")

        monkeypatch.setattr(archival_service, "_roll_up_queued_days", broken)

        summary = archival_service.run_daily_archival(db)

        assert (summary["deleted_live_rows"], db.query(SeriesSample).count()) == (1, 0)

    def test_retention_without_rollup_only_deletes(self, db: Session) -> None:
        self._settings(db, rollup_enabled=False, delete_after_days=30)
        DataPointSeriesFactory(recorded_at=datetime.now(timezone.utc) - timedelta(days=60))

        archival_service.run_daily_archival(db)

        assert db.query(SeriesSample).count() == 0
        assert db.query(SeriesAggregate).count() == 0

    @pytest.mark.parametrize(
        ("rollup_enabled", "delete_after_days", "growth"),
        [(True, None, "linear"), (False, 30, "bounded"), (True, 30, "linear_efficient")],
    )
    def test_growth_class_follows_what_deletion_leaves_behind(
        self, db: Session, rollup_enabled: bool, delete_after_days: int | None, growth: str
    ) -> None:
        self._settings(db, rollup_enabled=rollup_enabled, delete_after_days=delete_after_days)

        assert archival_service.get_settings(db).storage.growth_class == growth


class _Clock:
    """The queue's clock, moved by hand."""

    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


class TestFailedDaysAreRetried:
    """Real Postgres and Redis through the real run; only the failure and the clock are made up."""

    @pytest.fixture(autouse=True)
    def _rollup_on(self, db: Session) -> None:
        setting = db.get(ArchivalSetting, 1) or ArchivalSetting(id=1)
        setting.rollup_enabled, setting.delete_after_days = True, None
        db.add(setting)
        db.commit()

    @pytest.fixture
    def clock(self, monkeypatch: pytest.MonkeyPatch) -> _Clock:
        clock = _Clock()
        monkeypatch.setattr(rollup_queue, "_now", clock)
        return clock

    @pytest.fixture
    def fail_on(self, monkeypatch: pytest.MonkeyPatch) -> Callable[..., list[tuple[UUID, list[date]]]]:
        """Makes the roll-up fail for these sources, on ``day`` only where given, and work for every other one;
        ``fail`` stands in for the error. Asked again, it replaces what it made fail. Returns the calls."""
        roll_up = archival_service.rollup_repo.roll_up

        def install(
            *sources: DataSource, day: date | None = None, fail: Callable[[Session], None] | None = None
        ) -> list[tuple[UUID, list[date]]]:
            calls: list[tuple[UUID, list[date]]] = []
            failing_ids = {source.id for source in sources}

            def failing(db: Session, source_id: UUID, days: Iterable[date], *args: object) -> set[date]:
                days = list(days)
                calls.append((source_id, days))
                if source_id in failing_ids and (day is None or day in days):
                    if fail is not None:
                        fail(db)
                    raise RuntimeError("made-up failure")
                return roll_up(db, source_id, days, *args)

            monkeypatch.setattr(archival_service.rollup_repo, "roll_up", failing)
            return calls

        return install

    @staticmethod
    def _source(db: Session, *values: str, day: date = DAY) -> DataSource:
        source = DataSourceFactory()
        for hour, value in enumerate(values, start=10):
            DataPointSeriesFactory(
                mapping=source,
                series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate(),
                recorded_at=datetime.combine(day, datetime.min.time(), timezone.utc) + timedelta(hours=hour),
                value=Decimal(value),
            )
        db.commit()
        return source

    @staticmethod
    def _run(db: Session) -> int:
        return archival_service.roll_up_queued_days(db)

    @staticmethod
    def _held(source: DataSource) -> dict[date, float]:
        """The source's held days and when each is due."""
        held = get_redis_client().zrange(HELD_DAYS_KEY, 0, -1, withscores=True)
        pairs = [(*member.split(":"), due) for member, due in held]
        return {date.fromisoformat(day): due for source_id, day, due in pairs if source_id == str(source.id)}

    @staticmethod
    def _attempts(source: DataSource) -> dict[date, int]:
        counts = get_redis_client().hgetall(FAILED_ATTEMPTS_KEY)
        pairs = [(*member.split(":"), count) for member, count in counts.items()]
        return {date.fromisoformat(day): int(count) for source_id, day, count in pairs if source_id == str(source.id)}

    @staticmethod
    def _queued() -> set[str]:
        return set(get_redis_client().zrange(DIRTY_DAYS_KEY, 0, -1))

    @staticmethod
    def _behind(source: DataSource, last_day: date = DAY) -> set[date]:
        return queued_days([source.id], DAY, last_day).of(source.id)

    @staticmethod
    def _row(db: Session, source: DataSource) -> SeriesAggregate | None:
        return db.query(SeriesAggregate).filter(SeriesAggregate.data_source_id == source.id).one_or_none()

    def _assert_nothing_left(self, source: DataSource, behind: set[date] | None = None) -> None:
        """``behind`` for the dropped days, which reads still count from their samples."""
        assert (self._held(source), self._attempts(source), self._behind(source)) == ({}, {}, behind or set())
        assert (self._queued(), get_redis_client().scard(IN_PROGRESS_KEY)) == (set(), 0)

    def test_the_waits_and_the_limit(self) -> None:
        assert (MAX_ROLLUP_ATTEMPTS, RETRY_WAITS_SECONDS) == (5, (900, 3600, 14_400, 43_200))

    def test_a_day_that_failed_once_is_rolled_up_by_a_later_run(
        self, db: Session, clock: _Clock, fail_on: Callable
    ) -> None:
        source = self._source(db, "60", "80")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source)
        assert self._run(db) == 0

        fail_on()
        clock.now += RETRY_WAITS_SECONDS[0]
        rolled_up = self._run(db)

        row = self._row(db, source)
        assert row is not None, "the failed day was never rolled up"
        assert rolled_up == 1
        assert (row.avg, row.min, row.max, row.count) == (70, 60, 80, 2)
        self._assert_nothing_left(source)

    def test_a_failed_day_waits_until_it_is_due(self, db: Session, clock: _Clock, fail_on: Callable) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        calls = fail_on(source)

        self._run(db)

        assert (len(calls), has_dirty_days(), self._held(source)) == (1, False, {DAY: clock.now + 900})
        clock.now += 899
        self._run(db)
        assert (len(calls), self._attempts(source)) == (1, {DAY: 1})
        clock.now += 1
        self._run(db)
        assert (len(calls), self._attempts(source)) == (2, {DAY: 2})

    @pytest.mark.parametrize("beside_a_good_source", [False, True])
    def test_a_source_that_always_fails_stops_after_the_last_attempt(
        self, db: Session, clock: _Clock, fail_on: Callable, mocker: MockerFixture, beside_a_good_source: bool
    ) -> None:
        bad, good = self._source(db, "60"), self._source(db, "70")
        calls = fail_on(bad)
        logger = mocker.patch.object(_ARCHIVAL_SERVICE, "logger")
        requeue_dirty_days([(bad.id, DAY)])

        for wait in (*RETRY_WAITS_SECONDS, None):
            if beside_a_good_source:
                requeue_dirty_days([(good.id, DAY)])
            assert self._run(db) == int(beside_a_good_source)
            assert self._held(bad) == ({DAY: clock.now + wait} if wait else {})
            assert self._behind(bad) == {DAY}
            clock.now += wait or 1_000_000
        assert not has_dirty_days()
        self._run(db)

        assert [source_id for source_id, _ in calls].count(bad.id) == MAX_ROLLUP_ATTEMPTS
        self._assert_nothing_left(bad, behind={DAY})
        lines = [(line.args[0], line.kwargs["attempt"]) for line in logger.error.call_args_list]
        failed, dropped = "Rollup: days of a data source failed", "Rollup: gave up on days of a data source, out of "
        assert lines == [*((failed, attempt) for attempt in range(1, 5)), (f"{dropped}attempts", 5)]
        assert all(
            {key: value for key, value in line.kwargs.items() if key not in ("exc_info", "attempt")}
            == {"data_source_id": str(bad.id), "first_day": "2099-01-01", "last_day": "2099-01-01", "day_count": 1}
            for line in logger.error.call_args_list
        )

    def test_two_sources_that_always_fail_together_stop_too(
        self, db: Session, clock: _Clock, fail_on: Callable
    ) -> None:
        first, second = self._source(db, "60"), self._source(db, "70")
        calls = fail_on(first, second)
        requeue_dirty_days([(first.id, DAY), (second.id, DAY)])

        for wait in (*RETRY_WAITS_SECONDS, 0):
            with pytest.raises(RuntimeError, match="every data source of a batch failed"):
                self._run(db)
            assert (len(self._held(first)), len(self._held(second))) == ((1, 1) if wait else (0, 0))
            clock.now += wait
        assert self._run(db) == 0

        assert len(calls) == 2 * MAX_ROLLUP_ATTEMPTS
        self._assert_nothing_left(first, behind={DAY})
        self._assert_nothing_left(second, behind={DAY})

    @staticmethod
    def _add_steps(db: Session, source: DataSource, hour: int, value: int) -> None:
        DataPointSeriesFactory(
            mapping=source,
            series_type=SeriesTypeDefinitionFactory.get_or_create_steps(),
            recorded_at=datetime.combine(DAY, datetime.min.time(), timezone.utc) + timedelta(hours=hour),
            value=Decimal(value),
        )
        db.commit()

    def _fail_until_dropped(self, db: Session, clock: _Clock, source: DataSource) -> None:
        requeue_dirty_days([(source.id, DAY)])
        for wait in (*RETRY_WAITS_SECONDS, 0):
            self._run(db)
            clock.now += wait

    @staticmethod
    def _read_steps(db: Session, source: DataSource) -> list[tuple[date, Decimal | None]]:
        rows = SeriesAggregateRepository().day_rows_or_samples(
            db, source.user_id, [SeriesType.steps], DAY, DAY, from_samples=False
        )
        return [(day, row.sum) for row, day in rows]

    @pytest.mark.parametrize("older_row", [True, False])
    def test_reads_count_a_dropped_day_from_its_samples(
        self, db: Session, clock: _Clock, fail_on: Callable, monkeypatch: pytest.MonkeyPatch, older_row: bool
    ) -> None:
        monkeypatch.setattr(rollup_queue, "QUEUED_DAYS_TIMEOUT_SECONDS", 5)
        source = DataSourceFactory()
        self._add_steps(db, source, hour=10, value=100)
        if older_row:
            requeue_dirty_days([(source.id, DAY)])
            assert self._run(db) == 1
        self._add_steps(db, source, hour=11, value=50)
        fail_on(source)

        self._fail_until_dropped(db, clock, source)

        assert (self._held(source), self._attempts(source), has_dirty_days()) == ({}, {}, False)
        row = self._row(db, source)
        assert (row and row.sum) == (100 if older_row else None)
        assert self._read_steps(db, source) == [(DAY, 150)]

    def test_a_write_to_a_dropped_day_rolls_it_up_again(
        self, db: Session, clock: _Clock, fail_on: Callable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(rollup_queue, "QUEUED_DAYS_TIMEOUT_SECONDS", 5)
        source = DataSourceFactory()
        self._add_steps(db, source, hour=10, value=100)
        fail_on(source)
        self._fail_until_dropped(db, clock, source)
        assert (has_dirty_days(), self._behind(source)) == (False, {DAY})
        assert get_redis_client().smembers(QUEUED_SOURCES_KEY) == {str(source.id)}

        self._add_steps(db, source, hour=11, value=50)
        mark_dirty_days(db, [(source.id, DAY)])
        db.commit()
        fail_on()

        assert self._run(db) == 1
        self._assert_nothing_left(source)
        assert get_redis_client().scard(QUEUED_SOURCES_KEY) == 0
        row = self._row(db, source)
        assert row is not None
        assert (row.sum, self._read_steps(db, source)) == (150, [(DAY, 150)])

    def test_dropping_the_queue_drops_the_dropped_days_too(self, db: Session, clock: _Clock, fail_on: Callable) -> None:
        source = self._source(db, "60")
        fail_on(source)
        self._fail_until_dropped(db, clock, source)

        clear_dirty_days()

        assert get_redis_client().keys("series_rollup:*") == []

    def test_only_the_failing_commits_days_use_an_attempt(
        self, db: Session, clock: _Clock, fail_on: Callable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "ROLLUP_DAYS_PER_COMMIT", 1)
        days = [DAY + timedelta(days=n) for n in range(3)]
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, day) for day in days])
        calls = fail_on(source, day=days[1])

        assert self._run(db) == 1

        due = clock.now + 900
        assert (self._attempts(source), self._held(source)) == ({days[1]: 1}, {days[1]: due, days[2]: due})
        assert (self._row(db, source) is not None, self._behind(source, days[2])) == (True, set(days[1:]))
        assert [tried for _, tried in calls] == [[days[0]], [days[1]]]

    def test_days_behind_a_dropped_one_get_their_turn(
        self, db: Session, clock: _Clock, fail_on: Callable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "ROLLUP_DAYS_PER_COMMIT", 1)
        later = DAY + timedelta(days=1)
        source = self._source(db, "60", day=later)
        requeue_dirty_days([(source.id, DAY), (source.id, later)])
        fail_on(source, day=DAY)
        for wait in RETRY_WAITS_SECONDS:
            self._run(db)
            clock.now += wait

        self._run(db)

        assert (self._held(source), self._attempts(source)) == ({later: clock.now + RETRY_WAITS_SECONDS[0]}, {})
        clock.now += RETRY_WAITS_SECONDS[0]
        assert self._run(db) == 1
        assert self._row(db, source) is not None

    def _statement_timeout(self, db: Session) -> None:
        db.execute(text("SET LOCAL statement_timeout = 10"))
        db.execute(text("SELECT pg_sleep(5)"))

    def test_a_statement_timeout_uses_an_attempt(
        self, db: Session, clock: _Clock, fail_on: Callable, mocker: MockerFixture
    ) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source, fail=self._statement_timeout)
        logger = mocker.patch.object(_ARCHIVAL_SERVICE, "logger")

        self._run(db)

        assert (self._attempts(source), self._queued()) == ({DAY: 1}, set())
        assert isinstance(logger.error.call_args.kwargs["exc_info"], OperationalError)

    @pytest.mark.parametrize("reconnecting", [False, True])
    def test_a_lost_connection_uses_no_attempt(
        self, db: Session, engine: Engine, clock: _Clock, fail_on: Callable, reconnecting: bool
    ) -> None:
        """Before it in the same batch, a failure of the data itself still counts and a day done is not counted."""
        bad, done, lost = sorted((self._source(db, "60") for _ in range(3)), key=lambda source: source.id)
        requeue_dirty_days([(source.id, DAY) for source in (bad, done, lost)])
        order = [bad.id, done.id, lost.id]

        def lose_connection(_: Session) -> None:
            if reconnecting:
                create_engine("postgresql+psycopg://nobody@127.0.0.1:1/none").connect()
            with engine.connect() as connection:
                connection.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))

        def fail(db_session: Session) -> None:
            if len(calls) == 3:
                lose_connection(db_session)

        calls = fail_on(bad, lost, fail=fail)
        by_order = {f"user-{n}": [source_id] for n, source_id in enumerate(order)}

        with (
            patch.object(archival_service, "_sources_by_user", autospec=True, return_value=by_order),
            pytest.raises(DBAPIError),
        ):
            self._run(db)

        assert (self._attempts(bad), self._attempts(done), self._attempts(lost)) == ({DAY: 1}, {}, {})
        assert (self._held(bad).keys(), self._queued()) == ({DAY}, {f"{done.id}:{DAY}", f"{lost.id}:{DAY}"})
        assert get_redis_client().scard(IN_PROGRESS_KEY) == 0

    def test_a_soft_time_limit_keeps_the_count_as_it_was(self, db: Session, clock: _Clock, fail_on: Callable) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source)
        self._run(db)
        clock.now += RETRY_WAITS_SECONDS[0]

        def killed(_: Session) -> None:
            raise SoftTimeLimitExceeded()

        fail_on(source, fail=killed)
        with pytest.raises(SoftTimeLimitExceeded):
            self._run(db)

        assert (self._attempts(source), self._held(source)) == ({DAY: 1}, {})
        assert self._queued() == {f"{source.id}:{DAY}"}

    def test_days_a_run_had_no_time_for_keep_their_count(
        self, db: Session, clock: _Clock, fail_on: Callable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(_ARCHIVAL_SERVICE, "ROLLUP_DAYS_PER_COMMIT", 1)
        later = DAY + timedelta(days=1)
        source = self._source(db, "60")
        hold_failed_days(source.id, [DAY, later], [])
        clock.now += RETRY_WAITS_SECONDS[0]
        fail_on()
        out_of_time = iter([False, True])
        rollup_queue.queue_due_days()

        archival_service._roll_up_batch(
            db, pop_dirty_days(10), None, None, lambda: next(out_of_time), {source.user_id: set()}
        )

        assert (self._attempts(source), self._queued()) == ({later: 1}, {f"{source.id}:{later}"})

    def test_a_write_takes_a_held_day_back_at_once(self, db: Session, clock: _Clock, fail_on: Callable) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source)
        self._run(db)

        mark_dirty_days(db, [(source.id, DAY)])
        db.commit()

        assert (self._held(source), self._attempts(source), has_dirty_days()) == ({}, {}, True)
        fail_on(source)
        self._run(db)
        assert self._attempts(source) == {DAY: 1}
        mark_dirty_days(db, [(source.id, DAY)])
        db.commit()
        fail_on()
        assert self._run(db) == 1
        self._assert_nothing_left(source)

    def test_a_write_during_the_failing_run_is_rolled_up_at_once(
        self, db: Session, clock: _Clock, fail_on: Callable
    ) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source)
        self._run(db)
        clock.now += RETRY_WAITS_SECONDS[0]
        attempts_seen: list[dict[date, int]] = []

        def written_meanwhile(db_session: Session) -> None:
            attempts_seen.append(self._attempts(source))
            if len(attempts_seen) == 1:
                mark_dirty_days(db_session, [(source.id, DAY)])
                db_session.commit()

        calls = fail_on(source, fail=written_meanwhile)

        self._run(db)

        # The write's own attempt ran within the same run, and is the first one again.
        assert (len(calls), attempts_seen) == (2, [{DAY: 1}, {}])
        assert (self._attempts(source), self._held(source)) == ({DAY: 1}, {DAY: clock.now + 900})
        assert self._queued() == set()

    def test_a_held_day_put_on_the_queue_is_not_held_too(self, db: Session, clock: _Clock, fail_on: Callable) -> None:
        """As the script that merges duplicate sources does."""
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        fail_on(source)
        self._run(db)

        requeue_dirty_days([(source.id, DAY)])

        assert (self._held(source), self._queued()) == ({}, {f"{source.id}:{DAY}"})
        fail_on()
        assert self._run(db) == 1
        self._assert_nothing_left(source)

    def test_finishing_a_batch_leaves_a_held_day_alone(self, clock: _Clock) -> None:
        source_id = uuid4()
        requeue_dirty_days([(source_id, DAY)])
        batch = pop_dirty_days(10)
        hold_failed_days(source_id, [DAY], [])

        finish_dirty_days(batch)

        assert queued_days([source_id], DAY, DAY).days == {source_id: {DAY}}
        assert get_redis_client().hgetall(FAILED_ATTEMPTS_KEY) == {f"{source_id}:{DAY}": "1"}

    def test_dropping_the_queue_drops_the_held_days(self, clock: _Clock) -> None:
        hold_failed_days(uuid4(), [DAY], [DAY + timedelta(days=1)])

        clear_dirty_days()

        assert get_redis_client().keys("series_rollup:*") == []

    def test_the_failure_lines_carry_no_values(
        self, db: Session, clock: _Clock, fail_on: Callable, capsys: pytest.CaptureFixture[str]
    ) -> None:
        source = self._source(db, "60")
        requeue_dirty_days([(source.id, DAY)])
        value = f"made-up-{uuid4().hex}"  # not a literal: the traceback quotes source lines

        def rejected_value(db_session: Session) -> None:
            db_session.execute(text("SELECT CAST(:value AS integer)"), {"value": value})

        fail_on(source, fail=rejected_value)
        for wait in (*RETRY_WAITS_SECONDS, 0):
            self._run(db)
            clock.now += wait

        output = capsys.readouterr().out
        lines = [json.loads(line) for line in output.splitlines() if '"attempt"' in line]
        assert [line["attempt"] for line in lines] == [1, 2, 3, 4, 5]
        assert {line["error_type"] for line in lines} == {"DataError"}
        assert value not in output


class TestDailyActivity:
    def test_a_day_takes_the_providers_sums_and_our_heart_rate(self, db: Session) -> None:
        source = DataSourceFactory()
        provider_day(db, source, SeriesType.steps, DAY, sum=Decimal("8432"))
        DataPointSeriesFactory(
            mapping=source, recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc), value=Decimal("60")
        )
        DataPointSeriesFactory(
            mapping=source,
            series_type=SeriesTypeDefinitionFactory.get_or_create_steps(),
            recorded_at=datetime(2099, 1, 1, 12, tzinfo=timezone.utc),
            value=Decimal("500"),
        )
        roll_up_everything(db)

        (day,) = daily_activity(
            db, source.user_id, datetime(2099, 1, 1, tzinfo=timezone.utc), datetime(2099, 1, 2, tzinfo=timezone.utc)
        )

        # The provider's 8432 for the day, not our 500 from its one sample.
        assert (day["steps_sum"], day["hr_avg"], day["hr_min"]) == (8432, 60, 60)

    def test_sources_of_one_device_add_up(self, db: Session) -> None:
        user = UserFactory()
        first = DataSourceFactory(user=user, device_model="Watch", device_id="a")
        second = DataSourceFactory(user=user, device_model="Watch", device_id="b")
        provider_day(db, first, SeriesType.steps, DAY, sum=Decimal("3000"))
        provider_day(db, second, SeriesType.steps, DAY, sum=Decimal("2000"))

        days = daily_activity(
            db, first.user_id, datetime(2099, 1, 1, tzinfo=timezone.utc), datetime(2099, 1, 2, tzinfo=timezone.utc)
        )

        assert [day["steps_sum"] for day in days] == [5000]

    def test_a_devices_sources_weigh_the_same_in_its_heart_rate(self, db: Session) -> None:
        """A provider's day (count 1) next to ours from three samples: the mean of the two days, not of four."""
        user = UserFactory()
        first = DataSourceFactory(user=user, device_model="Watch", device_id="a")
        second = DataSourceFactory(user=user, device_model="Watch", device_id="b")
        provider_day(db, first, SeriesType.heart_rate, DAY, avg=Decimal("80"))
        for hour in (8, 12, 16):
            DataPointSeriesFactory(
                mapping=second, recorded_at=datetime(2099, 1, 1, hour, tzinfo=timezone.utc), value=Decimal("60")
            )
        roll_up_everything(db)

        (day,) = daily_activity(
            db, user.id, datetime(2099, 1, 1, tzinfo=timezone.utc), datetime(2099, 1, 2, tzinfo=timezone.utc)
        )

        assert day["hr_avg"] == 70


class TestRollupTask:
    def test_notifies_each_user_once_for_changed_days_only(self, db: Session) -> None:
        setting = db.get(ArchivalSetting, 1) or ArchivalSetting(id=1)
        setting.rollup_enabled = True
        db.add(setting)
        db.commit()
        user = UserFactory()
        first = DataSourceFactory(user=user)
        second = DataSourceFactory(user=user)
        third = DataSourceFactory()
        pairs = [(first, DAY), (second, DAY), (second, DAY + timedelta(days=1)), (third, DAY)]
        for source, day in pairs:
            DataPointSeriesFactory(
                mapping=source, recorded_at=datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc)
            )
        queued = [(source.id, day) for source, day in pairs]
        requeue_dirty_days(queued)

        with (
            patch(
                "app.integrations.celery.tasks.archival_task.SessionLocal", autospec=True, return_value=nullcontext(db)
            ),
            patch.object(_ARCHIVAL_SERVICE, "ROLLUP_BATCH_SIZE", 1),
            patch("app.services.outgoing_webhooks.events.on_sync_completed", autospec=True) as completed,
        ):
            assert roll_up_queued_days() == {"rolled_up_days": 4}
            assert {c.kwargs["user_id"]: c.kwargs["items_processed"] for c in completed.call_args_list} == {
                first.user_id: 2,
                third.user_id: 1,
            }
            assert completed.call_count == 2
            assert {c.kwargs["source"] for c in completed.call_args_list} == {"rollup"}

            completed.reset_mock()
            requeue_dirty_days(queued)
            assert roll_up_queued_days() == {"rolled_up_days": 4}
            completed.assert_not_called()

    def test_a_run_waits_out_one_already_in_progress(self, db: Session) -> None:
        get_redis_client().set("series_rollup:lock", "1")

        assert roll_up_queued_days() == {"skipped": "previous_run_in_progress"}

    def test_session_stats_can_change_without_a_day_row_changing(self, db: Session) -> None:
        setting = db.get(ArchivalSetting, 1) or ArchivalSetting(id=1)
        setting.rollup_enabled = True
        db.add(setting)
        db.commit()
        source = DataSourceFactory()
        start = datetime.combine(DAY, datetime.min.time(), tzinfo=timezone.utc)
        DataPointSeriesFactory(mapping=source, recorded_at=start + timedelta(minutes=5), value=Decimal(80))
        SeriesRollupRepository().roll_up(db, source.id, [DAY])
        db.commit()
        workout = EventRecordFactory(
            data_source=source, category="workout", start_datetime=start, duration_seconds=1200
        )
        repo = EventRecordRepository(EventRecord)
        before = repo.get_workout_statistics(db, [workout.id])
        requeue_dirty_days([(source.id, DAY)])

        with (
            patch(
                "app.integrations.celery.tasks.archival_task.SessionLocal", autospec=True, return_value=nullcontext(db)
            ),
            patch("app.services.outgoing_webhooks.events.on_sync_completed", autospec=True) as completed,
        ):
            roll_up_queued_days()

        assert repo.get_workout_statistics(db, [workout.id]) != before
        completed.assert_called_once()
        assert completed.call_args.kwargs["items_processed"] == 1

    def test_a_run_rolls_up_and_lets_the_next_one_in(self, db: Session) -> None:
        setting = db.get(ArchivalSetting, 1) or ArchivalSetting(id=1)
        setting.rollup_enabled = True
        db.add(setting)
        db.commit()

        with patch(
            "app.integrations.celery.tasks.archival_task.SessionLocal", autospec=True, return_value=nullcontext(db)
        ):
            assert roll_up_queued_days() == {"rolled_up_days": 0}
        assert get_redis_client().get("series_rollup:lock") is None

    def test_days_left_over_start_the_next_run_right_away(self, db: Session) -> None:
        """A run's budget is a minute; a busy instance must not wait 15 minutes for the next."""
        requeue_dirty_days([(str(uuid4()), date(2025, 1, 10))])

        with (
            patch(
                "app.integrations.celery.tasks.archival_task.SessionLocal", autospec=True, return_value=nullcontext(db)
            ),
            patch.object(archival_service, "roll_up_queued_days", autospec=True, return_value=0),
            patch.object(roll_up_queued_days, "apply_async", autospec=True) as next_run,
        ):
            roll_up_queued_days()

        next_run.assert_called_once_with(countdown=1)


class TestWorkoutStatistics:
    def _workout(self, db: Session, source: object, start: datetime, **detail: object) -> EventRecord:
        workout = EventRecordFactory(
            category="workout", data_source=source, start_datetime=start, duration_seconds=1800
        )
        EventRecordDetailRepository(EventRecordDetail).bulk_create(
            db, [EventRecordDetailCreate(record_id=workout.id, **detail)]
        )
        return workout

    def test_calories_take_the_declared_series_then_the_providers_figure_then_ours(self, db: Session) -> None:
        source = DataSourceFactory()
        energy = SeriesTypeDefinitionFactory.get_or_create_energy()
        declared = self._workout(
            db,
            source,
            datetime(2099, 1, 1, 8, tzinfo=timezone.utc),
            energy_burned=Decimal("500"),
            energy_series=SeriesType.total_energy,
        )
        undeclared = self._workout(
            db, source, datetime(2099, 1, 1, 12, tzinfo=timezone.utc), energy_burned=Decimal("300")
        )
        bare = self._workout(db, source, datetime(2099, 1, 1, 16, tzinfo=timezone.utc))
        DataPointSeriesFactory(
            mapping=source,
            series_type=energy,
            recorded_at=datetime(2099, 1, 1, 16, 10, tzinfo=timezone.utc),
            value=Decimal("40"),
        )
        roll_up_everything(db)

        statistics = EventRecordRepository(EventRecord).get_workout_statistics(
            db, [declared.id, undeclared.id, bare.id]
        )
        _, _, total, _ = EventRecordRepository(EventRecord).get_workout_totals(
            db, EventRecordQueryParams(), str(source.user_id)
        )

        assert statistics[declared.id]["provider_energy"] == Decimal("500")
        assert statistics[undeclared.id]["provider_energy"] is None
        assert statistics[bare.id]["own_energy"] == Decimal("40")
        assert total == Decimal("840")

    def test_totals_and_days_take_our_distance_where_the_provider_sent_none(self, db: Session) -> None:
        source = DataSourceFactory()
        distance = SeriesTypeDefinitionFactory.get_or_create_distance()
        declared = self._workout(db, source, datetime(2099, 1, 1, 8, tzinfo=timezone.utc), distance=Decimal("5000"))
        bare = self._workout(db, source, datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        for minute, value in [(5, "300"), (20, "700")]:
            DataPointSeriesFactory(
                mapping=source,
                series_type=distance,
                recorded_at=bare.start_datetime + timedelta(minutes=minute),
                value=Decimal(value),
            )
        roll_up_everything(db)
        repo = EventRecordRepository(EventRecord)

        _, _, _, total = repo.get_workout_totals(db, EventRecordQueryParams(), str(source.user_id))
        (day,) = repo.get_daily_workout_aggregates(
            db, source.user_id, datetime(2099, 1, 1, tzinfo=timezone.utc), datetime(2099, 1, 2, tzinfo=timezone.utc)
        )

        assert repo.get_workout_statistics(db, [declared.id, bare.id])[bare.id]["distance"] == Decimal("1000")
        assert (total, day["distance_meters"]) == (Decimal("6000"), 6000)

    def test_the_average_met_is_the_providers_workout_value_else_ours(self, db: Session) -> None:
        source = DataSourceFactory()
        effort = db.get(SeriesTypeDefinition, get_series_type_id(SeriesType.physical_effort))
        sent = self._workout(db, source, datetime(2099, 1, 1, 8, tzinfo=timezone.utc))
        bare = self._workout(db, source, datetime(2099, 1, 1, 12, tzinfo=timezone.utc))
        for workout in (sent, bare):
            for minute, value in [(5, "3"), (20, "5")]:
                DataPointSeriesFactory(
                    mapping=source,
                    series_type=effort,
                    recorded_at=workout.start_datetime + timedelta(minutes=minute),
                    value=Decimal(value),
                )
        AggregateRepository(EventRecordAggregate).upsert(
            db,
            [
                {
                    "record_id": sent.id,
                    "series_type_definition_id": get_series_type_id(SeriesType.physical_effort),
                    "computed_by": ComputedBy.PROVIDER,
                    "avg": Decimal("5.8"),
                    "count": 1,
                }
            ],
        )
        roll_up_everything(db)

        statistics = EventRecordRepository(EventRecord).get_workout_statistics(db, [sent.id, bare.id])

        assert (statistics[sent.id]["average_met"], statistics[bare.id]["average_met"]) == (
            Decimal("5.8"),
            Decimal("4"),
        )

    def test_a_workout_without_provider_heart_rate_takes_ours(self, db: Session) -> None:
        source = DataSourceFactory()
        start = datetime(2099, 1, 1, 8, tzinfo=timezone.utc)
        workout = self._workout(db, source, start)
        for minute, value in [(5, "120"), (20, "150")]:
            DataPointSeriesFactory(mapping=source, recorded_at=start + timedelta(minutes=minute), value=Decimal(value))
        roll_up_everything(db)

        stats = EventRecordRepository(EventRecord).get_workout_statistics(db, [workout.id])[workout.id]

        assert (stats["heart_rate_avg"], stats["heart_rate_max"]) == (Decimal("135"), Decimal("150"))
