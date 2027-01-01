"""The one-off repair of computed daily totals that don't match their samples: the task, its script and the undo.

The ``db`` fixture turns commits into savepoints, so these tests use real transactions. Every sample is made up.
"""

import importlib.util
import json
import logging
from collections import defaultdict
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import monotonic, sleep
from types import ModuleType
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pytest_mock import MockerFixture
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import InternalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool

from app.config import settings
from app.integrations import rollup_queue
from app.integrations.celery.tasks import repair_series_aggregates_task
from app.integrations.celery.tasks.repair_series_aggregates_task import (
    LOCK_KEY,
    MIGRATION,
    POSITION_KEY,
    bound_statements,
    repair_series_aggregates,
)
from app.integrations.redis_client import get_redis_client
from app.models import (
    DataMigration,
    DataSource,
    EventRecordAggregate,
    SeriesAggregate,
    SeriesAggregateRepair,
    SeriesSample,
)
from app.models.archival_setting import ArchivalSetting
from app.models.data_point_series_archive import DataPointSeriesArchive
from app.repositories.data_migration_repository import DataMigrationRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.schemas.enums import AggregationMethod, ComputedBy, PeriodKind, ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import CalendarPeriod, TimeSeriesSampleCreate
from app.services import series_aggregate_repair
from app.services.archival_service import archival_service
from app.services.series_aggregate_repair import Position, repair_sources
from app.utils.dates import local_date
from tests import factories
from tests.factories import DataSourceFactory, EventRecordFactory, UserFactory

_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "data_migrations" / "repair_series_aggregates.py"


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("repair_series_aggregates_script", _SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_script = _load_module()

DAY = date(2026, 3, 10)
BEFORE, AFTER = DAY - timedelta(days=1), DAY + timedelta(days=1)
STEPS, HEART_RATE = SeriesType.steps, SeriesType.heart_rate
OURS = ComputedBy.OPEN_WEARABLES
WEST = "-04:00"

type Sessions = sessionmaker[Session]


@pytest.fixture
def sessions(engine: Engine, mocker: MockerFixture) -> Generator[Sessions]:
    """Sessions that really commit, for the test, its factories, the task and the script."""
    own = create_engine(engine.url, poolclass=NullPool, hide_parameters=True)
    factory = sessionmaker(autocommit=False, autoflush=False, bind=own)
    mocker.patch.object(repair_series_aggregates_task, "SessionLocal", factory)
    mocker.patch.object(_script, "SessionLocal", factory)
    with factory() as seeding:
        token = factories.session_provider.set(lambda: seeding)
        factories.BaseFactory.reset_session()
        try:
            yield factory
        finally:
            seeding.rollback()
            factories.session_provider.reset(token)
            factories.BaseFactory.reset_session()
            with own.begin() as conn:
                conn.execute(text('TRUNCATE "user", provider_priority, data_source, data_migration CASCADE'))
                conn.execute(text("DELETE FROM archival_settings"))
            own.dispose()


@pytest.fixture
def seeding(sessions: Sessions) -> Session:
    return factories.get_factory_session()


@pytest.fixture(autouse=True)
def next_run(mocker: MockerFixture) -> Any:
    """The queueing of the next run, which these tests call themselves."""
    return mocker.patch.object(repair_series_aggregates, "apply_async")


def at(hour: float, day: date = DAY) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(hours=hour)


def add_samples(
    db: Session,
    source_id: UUID,
    values: dict[datetime, float],
    offset: str | None = WEST,
    series_type: SeriesType = STEPS,
) -> None:
    db.add_all(
        SeriesSample(
            data_source_id=source_id,
            series_type_definition_id=get_series_type_id(series_type),
            recorded_at=recorded_at,
            zone_offset=offset,
            value=Decimal(str(value)),
        )
        for recorded_at, value in values.items()
    )
    db.commit()


def add_row(
    db: Session,
    source_id: UUID,
    day: date,
    values: list[float],
    offset: str = "+00:00",
    series_type: SeriesType = STEPS,
    computed_by: ComputedBy = OURS,
) -> UUID:
    """A day row over these values, whatever the samples stored now."""
    period = CalendarPeriod.of_date(day, offset)
    numbers = [Decimal(str(value)) for value in values]
    row = SeriesAggregate(
        id=uuid4(),
        created_at=datetime(2026, 3, 12, 1, 2, 3, 456789, tzinfo=UTC),
        data_source_id=source_id,
        series_type_definition_id=get_series_type_id(series_type),
        period_kind=PeriodKind.DAY,
        period_start=period.start,
        period_end=period.end,
        zone_offset=period.zone_offset,
        computed_by=computed_by,
        sum=sum(numbers) if series_type is STEPS else None,
        avg=round(sum(numbers) / len(numbers), 7),
        min=min(numbers),
        max=max(numbers),
        last=numbers[-1],
        count=len(numbers),
    )
    db.add(row)
    db.commit()
    return row.id


def seed_wrong_days(db: Session, provider: ProviderName = ProviderName.APPLE) -> UUID:
    """A source whose samples moved from DAY to BEFORE: DAY's steps are too high and under the key of the old offset,
    BEFORE's too low, DAY's heart rate has no sample left, and BEFORE has no row for it yet."""
    source_id = DataSourceFactory(provider=provider).id
    db.commit()
    add_samples(db, source_id, {at(15, BEFORE): 50.1234567, at(1): 100, at(2): 200, at(12): 400, at(20): 500.5})
    add_samples(db, source_id, {at(3): 61}, series_type=HEART_RATE)
    add_row(db, source_id, DAY, [100, 200, 400, 500.5])
    add_row(db, source_id, BEFORE, [50.1234567], WEST)
    add_row(db, source_id, DAY, [61], series_type=HEART_RATE)
    # Right already.
    for day in (BEFORE - timedelta(days=1), AFTER):
        add_samples(db, source_id, {at(14, day): 70, at(15, day): 80})
        add_samples(db, source_id, {at(14, day): 65}, series_type=HEART_RATE)
        SeriesRollupRepository().recalculate_days(db, source_id, [day])
    db.commit()
    return source_id


WRONG = {"high": 1, "low": 1, "emptied": 1, "sources": 1}


def snapshot(sessions: Sessions, table: str = "series_aggregate") -> list[str]:
    with sessions() as db:
        return sorted(db.scalars(text(f"SELECT to_jsonb(t)::text FROM {table} t")))


def rows_of(db: Session, source_id: UUID) -> dict[tuple[int, date], tuple[int, Decimal]]:
    rows = db.query(SeriesAggregate).filter_by(data_source_id=source_id, computed_by=OURS).all()
    found = {(r.series_type_definition_id, local_date(r.period_start, r.zone_offset)): (r.count, r.avg) for r in rows}
    assert len(found) == len(rows), "two rows for one day"
    return found


def samples_of(db: Session, source_id: UUID) -> dict[tuple[int, date], tuple[int, Decimal]]:
    values = defaultdict(list)
    for sample in db.query(SeriesSample).filter_by(data_source_id=source_id):
        values[(sample.series_type_definition_id, local_date(sample.recorded_at, sample.zone_offset))].append(
            sample.value
        )
    return {key: (len(found), round(sum(found) / len(found), 7)) for key, found in values.items()}


def counts(result: dict) -> dict[str, int]:
    return {name: result[name] for name in ("high", "low", "emptied", "sources") if result[name]}


def is_done(sessions: Sessions) -> bool:
    with sessions() as db:
        return DataMigrationRepository().is_completed(db, MIGRATION)


def stored_position() -> list[Any]:
    stored = get_redis_client().get(POSITION_KEY)
    assert isinstance(stored, str)
    return json.loads(stored)


def copies(sessions: Sessions) -> dict[tuple[int, date], tuple[bool, bool, bool]]:
    """Per (type, day): whether its copy has a before and an after, and was restored."""
    with sessions() as db:
        rows = db.query(SeriesAggregateRepair).all()
        return {
            (r.series_type_definition_id, r.local_day): (
                r.before is not None,
                r.after is not None,
                r.restored_at is not None,
            )
            for r in rows
        }


class TestRepair:
    @pytest.mark.parametrize("provider", [ProviderName.APPLE, ProviderName.COROS, ProviderName.GARMIN])
    def test_high_low_and_emptied_rows_match_their_samples(
        self, sessions: Sessions, seeding: Session, provider: ProviderName
    ) -> None:
        source_id = seed_wrong_days(seeding, provider)
        before = snapshot(sessions)
        samples = snapshot(sessions, "series_sample")

        result = repair_series_aggregates()

        assert counts(result) == WRONG
        assert result["finished"]
        assert result["days"] == 2
        assert is_done(sessions)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)
            total = db.query(SeriesSample).filter_by(data_source_id=source_id).count()
            assert sum(count for count, _ in rows_of(db, source_id).values()) == total
        # The four right rows of the days beside them are the same to the byte, and no sample was written.
        assert len(set(before) & set(snapshot(sessions))) == 4
        assert snapshot(sessions, "series_sample") == samples
        steps, heart_rate = get_series_type_id(STEPS), get_series_type_id(HEART_RATE)
        assert copies(sessions) == {
            (steps, DAY): (True, True, False),
            (steps, BEFORE): (True, True, False),
            (heart_rate, DAY): (True, False, False),
            (heart_rate, BEFORE): (False, True, False),
        }

    def test_a_changed_offset_moves_the_row_to_its_new_key(self, sessions: Sessions, seeding: Session) -> None:
        source_id = seed_wrong_days(seeding)

        repair_series_aggregates()

        with sessions() as db:
            starts = {r.period_start for r in db.query(SeriesAggregate).filter_by(data_source_id=source_id)}
        assert CalendarPeriod.of_date(DAY, WEST).start in starts
        assert CalendarPeriod.of_date(DAY).start not in starts

    def test_a_second_run_changes_nothing(self, sessions: Sessions, seeding: Session) -> None:
        seed_wrong_days(seeding)
        repair_series_aggregates()
        after, saved = snapshot(sessions), snapshot(sessions, "series_aggregate_repair")
        seeding.query(DataMigration).delete()
        seeding.commit()

        assert counts(repair_series_aggregates()) == {}

        assert snapshot(sessions) == after
        assert snapshot(sessions, "series_aggregate_repair") == saved

    def test_an_avg_off_by_rounding_is_right(self, sessions: Sessions, seeding: Session) -> None:
        source_id = DataSourceFactory().id
        seeding.commit()
        add_samples(seeding, source_id, {at(14): 1, at(15): 1, at(16): 2, at(14, AFTER): 1, at(15, AFTER): 2})
        rounded, off = add_row(seeding, source_id, DAY, [1, 1, 2]), add_row(seeding, source_id, AFTER, [1, 2])
        for row_id, avg in ((rounded, "1.3333334"), (off, "1.5000002")):
            seeding.query(SeriesAggregate).filter_by(id=row_id).update({"avg": Decimal(avg)})
        seeding.commit()

        assert counts(repair_series_aggregates()) == {"high": 1, "sources": 1}

    def test_sleep_and_workout_rows_stay_as_they_are(self, sessions: Sessions, seeding: Session) -> None:
        source_id = seed_wrong_days(seeding)
        source = seeding.get(DataSource, source_id)
        for category, start in (("workout", at(11)), ("sleep", at(0))):
            record = EventRecordFactory(
                data_source=source, category=category, start_datetime=start, end_datetime=start + timedelta(hours=5)
            )
            seeding.add(
                EventRecordAggregate(
                    id=uuid4(),
                    record_id=record.id,
                    series_type_definition_id=get_series_type_id(STEPS),
                    computed_by=OURS,
                    sum=9,
                    avg=9,
                    count=1,
                )
            )
        seeding.commit()
        before = snapshot(sessions, "event_record_aggregate")
        assert len(before) == 2

        repair_series_aggregates()

        assert snapshot(sessions, "event_record_aggregate") == before

    def test_tells_consumers_and_queues_every_changed_day_for_the_merge(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        emit = mocker.patch.object(series_aggregate_repair, "emit_data_changed")
        mocker.patch.object(settings, "reconcile_enabled", True)
        source_id = seed_wrong_days(seeding)
        user_id = seeding.query(DataSource.user_id).filter_by(id=source_id).scalar()
        recent = date.today() - timedelta(days=3)
        add_samples(seeding, source_id, {at(14, recent): 5})
        add_row(seeding, source_id, recent, [5, 5], WEST)

        repair_series_aggregates()

        # One call per transaction: DAY and BEFORE are months before the other.
        options = {"source": "rollup", "operation": "repair_series_aggregates"}
        assert [(call.args, call.kwargs) for call in emit.call_args_list] == [
            ((user_id, 2), options),
            ((user_id, 1), options),
        ]
        assert rollup_queue.pop_reconcile_days(10) == [(user_id, day) for day in (recent, DAY, BEFORE)]

    def test_a_change_the_merge_queue_did_not_take_is_rolled_back(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        mocker.patch.object(series_aggregate_repair, "emit_data_changed")
        mocker.patch.object(settings, "reconcile_enabled", True)
        source_id = seed_wrong_days(seeding)
        user_id = seeding.query(DataSource.user_id).filter_by(id=source_id).scalar()
        before = snapshot(sessions)
        down = mocker.patch.object(rollup_queue, "queue_reconcile_days", side_effect=ConnectionError)
        assert repair_series_aggregates()["failed"] == 1
        assert snapshot(sessions) == before

        mocker.stop(down)
        assert repair_series_aggregates()["failed"] == 0
        assert snapshot(sessions) != before
        assert set(rollup_queue.pop_reconcile_days(10)) == {(user_id, DAY), (user_id, BEFORE)}


def spend_rollup_lock(mocker: MockerFixture, owner: Any, name: str) -> list[int]:
    """Make this function use up the rollup lock's time; returns the seconds left at the start of each call under it."""
    left: list[int] = []
    real = getattr(owner, name)

    def slow(*args: Any, **kwargs: Any) -> Any:
        if (ttl := cast(int, get_redis_client().ttl(rollup_queue.LOCK_KEY))) >= 0:
            left.append(ttl)
        result = real(*args, **kwargs)
        get_redis_client().expire(rollup_queue.LOCK_KEY, 5)
        return result

    mocker.patch.object(owner, name, side_effect=slow)
    return left


class TestRollupLock:
    """The rollup lock runs out after a fixed time, so a fix or restore starts it again as it goes."""

    def test_each_step_starts_its_time_again(self, sessions: Sessions, seeding: Session, mocker: MockerFixture) -> None:
        # A day per range, so the day the heart rate moved to is looked up beside it.
        mocker.patch.object(series_aggregate_repair, "MAX_DAYS_PER_RANGE", 1)
        seed_wrong_days(seeding)
        fix = [
            spend_rollup_lock(mocker, series_aggregate_repair, "_find"),
            spend_rollup_lock(mocker, series_aggregate_repair._repo, "day_rows"),
            spend_rollup_lock(mocker, series_aggregate_repair, "_queue_merge"),
        ]
        assert repair_series_aggregates()["finished"]
        # The first and last read of the rows are one step.
        fix[1] = fix[1][::2]
        assert all(fix)
        assert min(min(left) for left in fix) > 60

        restored = spend_rollup_lock(mocker, series_aggregate_repair._repo, "restore")
        _script.restore(dry_run=False)
        assert len(restored) > 1
        assert min(restored) > 60

    @pytest.mark.parametrize("taken", [False, True], ids=["expired", "taken by a rollup"])
    def test_a_fix_that_lost_it_saves_nothing_and_is_done_later(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture, taken: bool
    ) -> None:
        seed_wrong_days(seeding)
        before = snapshot(sessions)
        real = series_aggregate_repair._rollup_repo.recalculate_days

        def lose(*args: Any) -> set[date]:
            changed = real(*args)
            get_redis_client().delete(rollup_queue.LOCK_KEY)
            if taken:
                assert rollup_queue.take_lock()
            return changed

        lost = mocker.patch.object(series_aggregate_repair._rollup_repo, "recalculate_days", side_effect=lose)
        mocker.patch.object(repair_series_aggregates, "apply_async")
        run = repair_series_aggregates()
        assert (run["finished"], run["failed"], run["days"]) == (False, 0, 0)
        assert snapshot(sessions) == before
        # Another holder's lock is left alone.
        assert bool(get_redis_client().exists(rollup_queue.LOCK_KEY)) is taken

        mocker.stop(lost)
        get_redis_client().delete(rollup_queue.LOCK_KEY)
        assert repair_series_aggregates()["finished"]
        assert snapshot(sessions) != before


def seed_shared_key(db: Session, source_id: UUID, day: date = DAY, series_type: SeriesType = STEPS) -> None:
    """``day`` is too high and, recalculated at +14:00, starts at the same instant as the right row of the day before
    at -10:00: the two would share a key."""
    add_samples(db, source_id, {at(12, day - timedelta(days=1)): 5}, "-10:00", series_type)
    add_samples(db, source_id, {at(1, day): 7}, "+14:00", series_type)
    add_row(db, source_id, day - timedelta(days=1), [5], "-10:00", series_type)
    add_row(db, source_id, day, [7, 7], "+13:00", series_type)


def add_archive_row(db: Session, source_id: UUID, day: date, offset: str, series_type: SeriesType) -> None:
    db.add(
        DataPointSeriesArchive(
            id=uuid4(),
            data_source_id=source_id,
            series_type_definition_id=get_series_type_id(series_type),
            bucket_start_at=CalendarPeriod.of_date(day, offset).start,
            aggregation_type=AggregationMethod.SUM,
            value=1,
            sample_count=1,
        )
    )
    db.commit()


def seed_right_day(db: Session, source_id: UUID, day: date) -> None:
    add_samples(db, source_id, {at(14, day): 9})
    add_row(db, source_id, day, [9], WEST)


class TestSharedKey:
    """Two neighbouring days whose offsets are 24 hours apart share a key: one must never replace the other."""

    @pytest.fixture
    def source_id(self, seeding: Session) -> UUID:
        source_id = DataSourceFactory().id
        seeding.commit()
        return source_id

    @pytest.mark.parametrize("neighbour", ["live", "frozen"])
    def test_a_day_that_would_replace_its_neighbour_stays(
        self, sessions: Sessions, seeding: Session, source_id: UUID, mocker: MockerFixture, neighbour: str
    ) -> None:
        seed_shared_key(seeding, source_id)
        if neighbour == "frozen":
            seeding.query(SeriesSample).filter_by(data_source_id=source_id, zone_offset="-10:00").delete()
            seeding.merge(ArchivalSetting(id=1, rollup_enabled=True, deleted_before=DAY))
            seeding.commit()
        before = snapshot(sessions)
        warning = mocker.patch.object(series_aggregate_repair.logger, "warning")

        result = repair_series_aggregates()

        assert (counts(result), result["blocked"], result["failed"]) == ({"sources": 1}, 1, 0)
        assert snapshot(sessions) == before
        assert copies(sessions) == {}
        assert warning.call_args.kwargs == {"data_source_id": str(source_id), "day": DAY.isoformat()}
        assert is_done(sessions)
        assert repair_series_aggregates()["skipped"] == "done"

    def test_of_two_wrong_neighbours_one_is_repaired(
        self, sessions: Sessions, seeding: Session, source_id: UUID
    ) -> None:
        seed_shared_key(seeding, source_id)
        # The day before is wrong too, under another key.
        before_row = seeding.query(SeriesAggregate).filter_by(zone_offset="-10:00")
        before_row.delete()
        add_row(seeding, source_id, BEFORE, [5, 5], "-09:00")

        result = repair_series_aggregates()

        assert (counts(result), result["blocked"]) == ({"high": 1, "sources": 1}, 1)
        steps = get_series_type_id(STEPS)
        with sessions() as db:
            assert rows_of(db, source_id) == {(steps, BEFORE): (1, 5), (steps, DAY): (2, 7)}
        assert copies(sessions) == {(steps, BEFORE): (True, True, False)}
        assert is_done(sessions)

    def test_other_wrong_days_of_the_range_are_repaired(
        self, sessions: Sessions, seeding: Session, source_id: UUID
    ) -> None:
        seed_shared_key(seeding, source_id)
        for day in (DAY + timedelta(days=2), DAY + timedelta(days=3)):
            add_samples(seeding, source_id, {at(14, day): 9})
            add_row(seeding, source_id, day, [9, 9], WEST)

        result = repair_series_aggregates()

        assert (counts(result), result["days"], result["blocked"]) == ({"high": 2, "sources": 1}, 2, 1)
        with sessions() as db:
            wrong = {key for key, row in rows_of(db, source_id).items() if row != samples_of(db, source_id)[key]}
            assert wrong == {(get_series_type_id(STEPS), DAY)}

    def test_the_key_of_an_emptied_row_is_free(self, sessions: Sessions, seeding: Session, source_id: UUID) -> None:
        """The samples left DAY for the day before, whose new row starts where the emptied one did."""
        add_samples(seeding, source_id, {at(11, BEFORE): 5, at(12, BEFORE): 6}, "-10:00")
        add_row(seeding, source_id, DAY, [5, 6], "+14:00")
        add_row(seeding, source_id, BEFORE, [5], WEST)
        before = snapshot(sessions)

        result = repair_series_aggregates()

        assert (counts(result), result["blocked"]) == ({"low": 1, "emptied": 1, "sources": 1}, 0)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)
        assert _script.restore(dry_run=False)["skipped"] == 0
        assert snapshot(sessions) == before

    @pytest.mark.parametrize("beside", [False, True], ids=["one range", "two ranges"])
    def test_an_emptied_row_and_the_day_that_needs_its_key_go_together(
        self, sessions: Sessions, seeding: Session, source_id: UUID, beside: bool
    ) -> None:
        # The samples left DAY for the day before, and another day of the range stays blocked.
        add_samples(seeding, source_id, {at(11, BEFORE): 5, at(12, BEFORE): 6}, "-10:00")
        add_row(seeding, source_id, DAY, [5, 6], "+14:00")
        add_row(seeding, source_id, BEFORE, [5], WEST)
        blocked = DAY + timedelta(days=4)
        seed_shared_key(seeding, source_id, blocked)
        if beside:
            seed_right_day(seeding, source_id, BEFORE - timedelta(days=6))

        result = repair_series_aggregates()

        assert (result["low"], result["emptied"], result["failed"]) == (1, 1, 0)
        with sessions() as db:
            stored, actual = rows_of(db, source_id), samples_of(db, source_id)
            assert stored.keys() == actual.keys()
            assert {day for (type_id, day), row in stored.items() if row != actual[(type_id, day)]} == {blocked}

    @pytest.mark.parametrize("holder", [BEFORE, AFTER], ids=["moved back", "moved on"])
    @pytest.mark.parametrize("beside", [False, True], ids=["one range", "two ranges"])
    def test_an_emptied_row_stays_while_the_day_with_its_samples_is_blocked(
        self, sessions: Sessions, seeding: Session, source_id: UUID, holder: date, beside: bool
    ) -> None:
        """Deleted alone, its samples would be in no total."""
        seed_shared_key(seeding, source_id, holder, HEART_RATE)
        moved = {at(1): 5, at(2): 6} if holder == BEFORE else {at(21): 5, at(22): 6}
        add_samples(seeding, source_id, moved, WEST if holder == BEFORE else "+05:00")
        add_row(seeding, source_id, DAY, [5, 6])
        add_row(seeding, source_id, holder, [5], WEST)
        if beside:
            seed_right_day(seeding, source_id, min(DAY, holder) - timedelta(days=6))
        before = snapshot(sessions)

        result = repair_series_aggregates()

        assert (counts(result), result["blocked"], result["failed"]) == ({"sources": 1}, 2, 0)
        assert snapshot(sessions) == before
        assert copies(sessions) == {}
        assert is_done(sessions)

    @pytest.mark.parametrize("beside", [False, True], ids=["one range", "two ranges"])
    def test_a_day_without_a_row_gets_one_when_the_emptied_row_goes(
        self, sessions: Sessions, seeding: Session, source_id: UUID, beside: bool
    ) -> None:
        """No row is wrong on the day the samples moved to, so nothing else would count them there."""
        add_samples(seeding, source_id, {at(1): 5, at(2): 6})
        add_row(seeding, source_id, DAY, [5, 6])
        if beside:
            seed_right_day(seeding, source_id, DAY - timedelta(days=6))
        before = snapshot(sessions)

        result = repair_series_aggregates()

        assert (counts(result), result["blocked"], result["days"]) == ({"emptied": 1, "sources": 1}, 0, 2)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)
        with sessions() as db:
            assert series_aggregate_repair.restore_copies(db)["restored"] == 2
        assert snapshot(sessions) == before

    @pytest.mark.parametrize("closed_by", ["old archive", "old archive of another series", "retention"])
    @pytest.mark.parametrize("has_row", [True, False])
    def test_an_emptied_row_stays_when_its_samples_moved_to_a_day_left_alone(
        self, sessions: Sessions, seeding: Session, source_id: UUID, closed_by: str, has_row: bool
    ) -> None:
        """Deleted, its samples would be in no total. The wrong day after it is put right all the same."""
        add_samples(seeding, source_id, {at(1): 5, at(2): 6})
        add_row(seeding, source_id, DAY, [5, 6])
        add_samples(seeding, source_id, {at(14, AFTER): 9})
        add_row(seeding, source_id, AFTER, [9, 9], WEST)
        if has_row:
            add_row(seeding, source_id, BEFORE, [50], WEST)
        archived = STEPS if closed_by == "old archive" else HEART_RATE
        if closed_by == "retention":
            seeding.merge(ArchivalSetting(id=1, rollup_enabled=True, deleted_before=DAY))
            seeding.commit()
        elif closed_by == "old archive" and not has_row:
            pytest.skip("an archive row is known by the day row built from it")
        else:
            if archived is HEART_RATE:
                add_samples(seeding, source_id, {at(14, BEFORE): 61}, series_type=HEART_RATE)
                add_row(seeding, source_id, BEFORE, [60, 62], WEST, HEART_RATE)
            add_archive_row(seeding, source_id, BEFORE, WEST, archived)
        steps = get_series_type_id(STEPS)
        with sessions() as db:
            before = rows_of(db, source_id)
        with sessions() as db:
            dry = repair_sources(db, Position(), 60, dry_run=True)

        result = repair_series_aggregates()

        assert (counts(result), result["kept"], result["blocked"]) == ({"high": 1, "sources": 1}, 1, 0)
        assert (dry.done["high"], dry.done["emptied"], dry.done["kept"]) == (1, 0, 1)
        with sessions() as db:
            assert rows_of(db, source_id) == before | {(steps, AFTER): (1, 9)}
        assert is_done(sessions)

    def test_a_day_with_a_row_from_the_old_archive_stays_whole(
        self, sessions: Sessions, seeding: Session, source_id: UUID
    ) -> None:
        """Recalculating the wrong steps would rewrite the heart rate too, from the few samples left."""
        add_samples(seeding, source_id, {at(14): 9})
        add_row(seeding, source_id, DAY, [9, 9], WEST)
        add_samples(seeding, source_id, {at(15): 61}, series_type=HEART_RATE)
        add_row(seeding, source_id, DAY, [60, 62, 64], WEST, HEART_RATE)
        add_archive_row(seeding, source_id, DAY, WEST, HEART_RATE)
        before = snapshot(sessions)

        assert counts(repair_series_aggregates()) == {}

        assert snapshot(sessions) == before
        assert is_done(sessions)

    def test_restore_undoes_a_day_that_took_the_key_another_gave_up(
        self, sessions: Sessions, seeding: Session, source_id: UUID
    ) -> None:
        add_samples(seeding, source_id, {at(12, BEFORE): 5}, "-10:00")
        add_samples(seeding, source_id, {at(1): 7}, "+13:00")
        add_row(seeding, source_id, BEFORE, [5, 5], "+00:00")
        add_row(seeding, source_id, DAY, [7, 7], "+14:00")
        before = snapshot(sessions)
        assert counts(repair_series_aggregates()) == {"high": 2, "sources": 1}

        done = _script.restore(dry_run=False)

        assert (done["restored"], done["skipped"]) == (2, 0)
        assert snapshot(sessions) == before

    def test_restore_brings_back_every_row_of_a_source_with_all_kinds(
        self, sessions: Sessions, seeding: Session
    ) -> None:
        source_id = seed_wrong_days(seeding)
        seed_shared_key(seeding, source_id, AFTER + timedelta(days=2))
        before = snapshot(sessions)
        result = repair_series_aggregates()
        assert (counts(result), result["blocked"]) == (WRONG, 1)
        assert snapshot(sessions) != before

        assert _script.restore(dry_run=False)["skipped"] == 0

        assert snapshot(sessions) == before


class TestSlowRanges:
    @pytest.fixture
    def time_out(self, mocker: MockerFixture) -> Callable[[Callable[[UUID, list[date]], bool]], list[list[date]]]:
        """Make finding these ranges hit a real statement timeout; returns every range asked for."""
        wrong_rows = series_aggregate_repair._repo.wrong_rows

        def install(slow: Callable[[UUID, list[date]], bool]) -> list[list[date]]:
            asked: list[list[date]] = []

            def find(db: Session, source_id: UUID, days: list[date]) -> Any:
                asked.append(days)
                if slow(source_id, days):
                    db.execute(text("SET LOCAL statement_timeout = '5ms'"))
                    db.execute(text("SELECT pg_sleep(5)"))
                return wrong_rows(db, source_id, days)

            mocker.patch.object(series_aggregate_repair._repo, "wrong_rows", side_effect=find)
            return asked

        return install

    # The first find reads four days; the one under the locks only the two wrong ones.
    @pytest.mark.parametrize("slow_days", [4, 2], ids=["first find", "find under the locks"])
    def test_a_range_that_times_out_is_done_a_day_at_a_time(
        self, sessions: Sessions, seeding: Session, time_out: Callable[..., Any], slow_days: int
    ) -> None:
        source_id = seed_wrong_days(seeding)
        # In the same range: kept, and counted once however often the range is read.
        add_row(seeding, source_id, AFTER + timedelta(days=1), [1, 2])
        slow_days += slow_days == 4
        asked = time_out(lambda _, days: len(days) == slow_days)
        found = _script.dry_run_repair()

        result = repair_series_aggregates()

        names = ("high", "low", "emptied", "kept", "sources", "failed")
        expected = {**WRONG, "kept": 1, "failed": 0}
        assert {name: result[name] for name in names} == expected
        assert {name: found[name] for name in names} == expected
        assert result["days"] == 2
        assert sum(len(days) == slow_days for days in asked) == (2 if slow_days == 5 else 1)
        assert is_done(sessions)
        assert rollup_queue.take_lock() is not None
        with sessions() as db:
            stored = rows_of(db, source_id)
            stored.pop((get_series_type_id(STEPS), AFTER + timedelta(days=1)))
            assert stored == samples_of(db, source_id)

    def test_a_recalculation_that_times_out_is_done_a_day_at_a_time(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        source_id = DataSourceFactory().id
        seeding.commit()
        for day in (BEFORE, DAY):
            add_samples(seeding, source_id, {at(14, day): 9})
            add_row(seeding, source_id, day, [9, 9], WEST)
        recalculate_days = series_aggregate_repair._rollup_repo.recalculate_days

        def slow(db: Session, source_id: UUID, days: set[date]) -> Any:
            if len(days) > 1:
                db.execute(text("SET LOCAL statement_timeout = '5ms'"))
                db.execute(text("SELECT pg_sleep(5)"))
            return recalculate_days(db, source_id, days)

        recalculate = mocker.patch.object(series_aggregate_repair._rollup_repo, "recalculate_days", side_effect=slow)

        result = repair_series_aggregates()

        assert (counts(result), result["days"], result["failed"]) == ({"high": 2, "sources": 1}, 2, 0)
        assert recalculate.call_count == 3
        assert is_done(sessions)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)

    def test_a_day_that_always_times_out_fails_its_source_only(
        self, sessions: Sessions, seeding: Session, time_out: Callable[..., Any], mocker: MockerFixture
    ) -> None:
        first, second = sorted([seed_wrong_days(seeding), seed_wrong_days(seeding)])
        time_out(lambda source_id, days: source_id == first and DAY in days)
        error = mocker.patch.object(series_aggregate_repair.logger, "error")

        assert _script.dry_run_repair()["failed"] == 1
        result = repair_series_aggregates()

        assert result["failed"] == 1
        assert error.call_args.kwargs["error_type"] == "QueryCanceled"
        assert not is_done(sessions)
        with sessions() as db:
            assert rows_of(db, second) == samples_of(db, second)
            steps = get_series_type_id(STEPS)
            assert rows_of(db, first)[(steps, DAY)] != samples_of(db, first)[(steps, DAY)]

    def test_another_error_is_not_tried_again(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        seed_wrong_days(seeding)
        find = mocker.patch.object(
            series_aggregate_repair._repo, "wrong_rows", side_effect=lambda db, *_: db.execute(text("SELECT 1 / 0"))
        )

        assert repair_series_aggregates()["failed"] == 1

        find.assert_called_once()

    def test_a_run_resumes_inside_a_slow_range(
        self,
        sessions: Sessions,
        seeding: Session,
        time_out: Callable[..., Any],
        mocker: MockerFixture,
    ) -> None:
        mocker.patch.object(repair_series_aggregates_task, "_BUDGET_SECONDS", 0)
        source_id = seed_wrong_days(seeding)
        time_out(lambda _, days: len(days) > 1)

        results = [repair_series_aggregates()]
        positions = []
        while not results[-1]["finished"]:
            assert len(results) < 7
            positions.append(tuple(stored_position()[1:3]))
            results.append(repair_series_aggregates())

        # The first run did one day; each later one the next.
        days = [BEFORE, DAY, AFTER]
        assert positions[:3] == [(str(source_id), day.isoformat()) for day in days]
        assert {name: sum(r[name] for r in results) for name in ("high", "low", "emptied", "failed")} == {
            "high": 1,
            "low": 1,
            "emptied": 1,
            "failed": 0,
        }
        assert is_done(sessions)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)


class TestLeftAlone:
    @pytest.mark.parametrize("period_holds", ["fewer", "none"])
    def test_an_emptied_row_without_enough_moved_samples(
        self, sessions: Sessions, seeding: Session, period_holds: str
    ) -> None:
        source_id = DataSourceFactory().id
        seeding.commit()
        # Its samples of another type don't count either.
        add_samples(seeding, source_id, {at(1): 61, at(2): 62}, series_type=HEART_RATE)
        SeriesRollupRepository().recalculate_days(seeding, source_id, [BEFORE])
        if period_holds == "fewer":
            add_samples(seeding, source_id, {at(1): 100})
            SeriesRollupRepository().recalculate_days(seeding, source_id, [BEFORE])
        add_row(seeding, source_id, DAY, [100, 200])
        before = snapshot(sessions)

        result = repair_series_aggregates()

        assert (counts(result), result["kept"]) == ({}, 1)
        assert snapshot(sessions) == before
        assert copies(sessions) == {}

    @pytest.mark.parametrize(
        "case", ["provider", "reconciled", "global cutoff", "source mark", "old archive", "detached"]
    )
    def test_rows_the_repair_never_touches(self, sessions: Sessions, seeding: Session, case: str) -> None:
        source_id = seed_wrong_days(seeding)
        source = seeding.query(DataSource).filter_by(id=source_id)
        match case:
            case "provider":
                rows = seeding.query(SeriesAggregate).filter_by(data_source_id=source_id)
                rows.update({"computed_by": ComputedBy.PROVIDER})
            case "reconciled":
                source.update({"provider": ProviderName.INTERNAL, "source": "reconciled"})
            case "global cutoff":
                seeding.merge(ArchivalSetting(id=1, rollup_enabled=True, deleted_before=AFTER))
            case "source mark":
                rollup_queue.mark_source_deleted_before(source_id, AFTER)
            case "old archive":
                seeding.add_all(
                    DataPointSeriesArchive(
                        id=uuid4(),
                        data_source_id=source_id,
                        series_type_definition_id=row.series_type_definition_id,
                        bucket_start_at=row.period_start,
                        aggregation_type=AggregationMethod.SUM,
                        value=1,
                        sample_count=row.count,
                    )
                    for row in seeding.query(SeriesAggregate).filter_by(data_source_id=source_id)
                )
            case "detached":
                source.update({"user_id": None})
        seeding.commit()
        before = snapshot(sessions)

        assert counts(repair_series_aggregates()) == {}

        assert snapshot(sessions) == before
        assert is_done(sessions)

    def test_only_the_days_before_the_cutoff_are_frozen(self, sessions: Sessions, seeding: Session) -> None:
        seed_wrong_days(seeding)
        seeding.merge(ArchivalSetting(id=1, rollup_enabled=True, deleted_before=DAY))
        seeding.commit()

        result = repair_series_aggregates()

        # The emptied row's sample moved behind the cutoff.
        assert (counts(result), result["kept"]) == ({"high": 1, "sources": 1}, 1)


class TestRuns:
    def test_a_failing_source_does_not_stop_the_others(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        first, second = sorted([seed_wrong_days(seeding), seed_wrong_days(seeding)])
        untouched = rows_of(seeding, first)
        seeding.rollback()
        mark = rollup_queue.source_deleted_before

        def unreadable(source_id: UUID) -> date | None:
            if source_id == first:
                raise ConnectionError
            return mark(source_id)

        failing = mocker.patch.object(rollup_queue, "source_deleted_before", side_effect=unreadable)
        error = mocker.patch.object(series_aggregate_repair.logger, "error")
        result = repair_series_aggregates()

        assert (counts(result), result["failed"]) == (WRONG, 1)
        assert error.call_args.kwargs["error_type"] == "ConnectionError"
        assert not is_done(sessions)
        with sessions() as db:
            assert rows_of(db, first) == untouched
            assert rows_of(db, second) == samples_of(db, second)

        mocker.stop(failing)
        assert counts(repair_series_aggregates()) == WRONG
        assert is_done(sessions)

    def test_a_change_without_a_copy_is_rolled_back(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        seed_wrong_days(seeding)
        before = snapshot(sessions)
        mocker.patch.object(series_aggregate_repair._repo, "save_changes", side_effect=RuntimeError)

        assert repair_series_aggregates()["failed"] == 1

        assert snapshot(sessions) == before
        assert rollup_queue.take_lock() is not None

    def test_a_source_too_large_for_one_run_gets_done(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        """Without time for more, each run still does the next range of days, right ones included."""
        mocker.patch.object(repair_series_aggregates_task, "_BUDGET_SECONDS", 0)
        source_id = seed_wrong_days(seeding)
        for months in range(1, 4):
            day = DAY + timedelta(days=40 * months)
            add_samples(seeding, source_id, {at(14, day): 5})
            add_row(seeding, source_id, day, [5] if months < 3 else [5, 5], WEST)

        result, runs = repair_series_aggregates(), 1
        while not result["finished"]:
            assert runs < 7
            assert not is_done(sessions)
            result, runs = repair_series_aggregates(), runs + 1

        assert is_done(sessions)
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)

    def test_a_busy_rollup_ends_the_run_and_a_later_one_finishes(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        mocker.patch.object(series_aggregate_repair, "LOCK_WAIT_SECONDS", 0.2)
        mocker.patch.object(series_aggregate_repair, "_LOCK_POLL_SECONDS", 0.05)
        source_id = seed_wrong_days(seeding)
        before = snapshot(sessions)
        token = rollup_queue.take_lock()
        assert token is not None

        assert not repair_series_aggregates()["finished"]

        assert snapshot(sessions) == before
        assert copies(sessions) == {}
        assert not is_done(sessions)
        assert stored_position()[1] == str(source_id)

        rollup_queue.release_lock(token)
        assert repair_series_aggregates()["finished"]
        with sessions() as db:
            assert rows_of(db, source_id) == samples_of(db, source_id)

    def test_a_failure_early_in_the_pass_leaves_it_unfinished(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        """Whichever run ends the pass knows of it, and the next pass starts from the first source again."""
        mocker.patch.object(repair_series_aggregates_task, "_BUDGET_SECONDS", 0)
        first, second = sorted([seed_wrong_days(seeding), seed_wrong_days(seeding)])
        fix = series_aggregate_repair._fix

        def failing(db: Session, source_id: UUID, days: list[date]) -> Any:
            if source_id == first:
                raise RuntimeError
            return fix(db, source_id, days)

        patched = mocker.patch.object(series_aggregate_repair, "_fix", side_effect=failing)
        for expected in (False, True):
            result = repair_series_aggregates()
            runs = 1
            while not result["finished"]:
                assert runs < 12
                result, runs = repair_series_aggregates(), runs + 1
            assert result["failed"] == (0 if expected else 1)
            assert is_done(sessions) == expected
            assert get_redis_client().get(POSITION_KEY) is None
            patched.side_effect = fix
        with sessions() as db:
            assert rows_of(db, first) == samples_of(db, first)

    def test_a_run_that_lost_its_lock_leaves_the_position_alone(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        mocker.patch.object(repair_series_aggregates_task, "_BUDGET_SECONDS", 0)
        source_id = seed_wrong_days(seeding)
        theirs = json.dumps([None, str(source_id), DAY.isoformat(), 1])
        wrong_rows = series_aggregate_repair._repo.wrong_rows

        def taken_over(*args: Any) -> Any:
            get_redis_client().set(LOCK_KEY, "another run")
            get_redis_client().set(POSITION_KEY, theirs)
            return wrong_rows(*args)

        mocker.patch.object(series_aggregate_repair._repo, "wrong_rows", side_effect=taken_over)

        repair_series_aggregates()

        assert get_redis_client().get(POSITION_KEY) == theirs

    def test_one_run_at_a_time(self) -> None:
        get_redis_client().set(LOCK_KEY, "1")
        assert repair_series_aggregates() == {"skipped": "previous_run_in_progress"}

    def test_a_finished_repair_only_deletes_old_copies(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture
    ) -> None:
        mocker.patch.object(series_aggregate_repair, "_OLD_COPIES_PER_COMMIT", 2)
        source_id = DataSourceFactory().id
        seeding.flush()
        now = datetime.now(UTC)
        ages = [29, 31, 32, 33]
        seeding.add_all(
            SeriesAggregateRepair(
                id=uuid4(),
                created_at=now - timedelta(days=age),
                data_source_id=source_id,
                series_type_definition_id=get_series_type_id(STEPS),
                local_day=DAY - timedelta(days=age),
                before={"count": 1},
            )
            for age in ages
        )
        DataMigrationRepository().mark_completed(seeding, MIGRATION)
        seeding.commit()

        assert repair_series_aggregates() == {"skipped": "done", "deleted_copies": 3}

        assert [day for _, day in copies(sessions)] == [DAY - timedelta(days=29)]

    def test_logs_hold_no_value_and_no_user(
        self, sessions: Sessions, seeding: Session, mocker: MockerFixture, capsys: pytest.CaptureFixture[str]
    ) -> None:
        records: list[str] = []

        class Recorder(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(f"{record.getMessage()} {record.__dict__}")

        user_id = UserFactory(id="made-up-user-7391").id
        first, second = (DataSourceFactory(user=seeding.merge(UserFactory._meta.model(id=user_id))).id for _ in "ab")
        seeding.commit()
        for source_id in (first, second):
            add_samples(seeding, source_id, {at(14): 48213.5})
            add_row(seeding, source_id, DAY, [48213.5, 59317.25], WEST)
        # The database names the rejected row in its error.
        seeding.execute(
            text("ALTER TABLE series_aggregate_repair ADD CONSTRAINT made_up CHECK (data_source_id <> '%s')" % first)
        )
        seeding.commit()
        handler = Recorder()
        logging.getLogger("app").addHandler(handler)
        try:
            result = repair_series_aggregates()
            DataMigrationRepository().mark_completed(seeding, MIGRATION)
            seeding.commit()
            _script.restore(dry_run=False)
        finally:
            logging.getLogger("app").removeHandler(handler)
            seeding.execute(text("ALTER TABLE series_aggregate_repair DROP CONSTRAINT made_up"))
            seeding.commit()

        assert (result["failed"], result["high"]) == (1, 1)
        assert any("CheckViolation" in record for record in records)
        assert any(str(second) in record for record in records)
        output = capsys.readouterr()
        for secret in (user_id, "48213", "59317", "53765"):
            assert not [r for r in [*records, output.out, output.err, str(result)] if secret in r]


def _import(db: Session, user_id: str, values: dict[datetime, int], offset: str) -> None:
    """An SDK upload, up to its commit."""
    DataPointSeriesRepository(SeriesSample).bulk_create(
        db,
        [
            TimeSeriesSampleCreate(
                user_id=user_id,
                provider=ProviderName.APPLE.value,
                source="made-up-app",
                device_model="Test Watch",
                recorded_at=recorded_at,
                zone_offset=offset,
                value=value,
                series_type=STEPS,
            )
            for recorded_at, value in values.items()
        ],
    )


def _wait_until_blocked(db: Session, pids: list[int]) -> None:
    deadline = monotonic() + 5
    while not (pids and db.scalar(text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))"), {"pid": pids[0]})):
        assert monotonic() < deadline, "the fix never waited for the upload"
        sleep(0.01)


class TestOverlap:
    @pytest.mark.parametrize("moves", ["back to the day", "off the day"])
    def test_an_upload_moving_samples_goes_first(self, sessions: Sessions, seeding: Session, moves: str) -> None:
        """What the fix found before it waited for the upload is out of date once it gets its turn."""
        user_id = UserFactory().id
        seeding.merge(ArchivalSetting(id=1, rollup_enabled=True))
        seeding.commit()
        values = {at(1): 100, at(2): 200} if moves == "back to the day" else {at(1): 100, at(12): 400}
        old, new = (WEST, "+00:00") if moves == "back to the day" else ("+00:00", WEST)
        _import(seeding, user_id, values, old)
        seeding.commit()
        source_id = seeding.query(DataSource.id).filter_by(user_id=user_id).scalar()
        archival_service.roll_up_queued_days(seeding, reconcile=False)
        if moves == "back to the day":
            add_row(seeding, source_id, DAY, [100, 200])
        else:
            seeding.query(SeriesAggregate).filter_by(data_source_id=source_id).delete()
            add_row(seeding, source_id, DAY, [100, 400, 500])
        pids: list[int] = []

        def fix() -> Any:
            # One connection throughout, so its backend is known.
            with seeding.get_bind().connect() as connection, Session(connection) as db:
                bound_statements(db)
                pids.append(db.scalar(text("SELECT pg_backend_pid()")))
                db.rollback()
                return repair_sources(db, Position(), 60)

        with ThreadPoolExecutor(1) as pool, sessions() as upload:
            _import(upload, user_id, values, new)
            fixing = pool.submit(fix)
            try:
                _wait_until_blocked(upload, pids)
            except BaseException:
                upload.rollback()
                raise
            upload.commit()
            run = fixing.result(timeout=5)

        assert run.finished
        assert not run.done["failed"]
        steps = get_series_type_id(STEPS)
        with sessions() as db:
            assert rows_of(db, source_id)[(steps, DAY)] == samples_of(db, source_id)[(steps, DAY)]
            db.rollback()
            archival_service.roll_up_queued_days(db, reconcile=False)
            assert rows_of(db, source_id) == samples_of(db, source_id)


class TestDryRun:
    def test_counts_what_the_repair_then_reports_and_writes_nothing(
        self, sessions: Sessions, seeding: Session, capsys: pytest.CaptureFixture[str]
    ) -> None:
        source_id = seed_wrong_days(seeding)
        seed_wrong_days(seeding, ProviderName.GARMIN)
        add_row(seeding, source_id, AFTER + timedelta(days=60), [1, 2])
        before = snapshot(sessions)

        found = _script.dry_run_repair()

        assert snapshot(sessions) == before
        assert copies(sessions) == {}
        assert not is_done(sessions)
        out = capsys.readouterr().out
        assert "2 too high, 2 too low, 2 emptied days to delete; 1 emptied days left" in out
        assert "2 with wrong totals, 0 failed" in out
        assert "counts it as blocked" in out
        assert str(source_id) not in out
        result = repair_series_aggregates()
        names = ("high", "low", "emptied", "kept", "sources", "failed")
        assert {name: found[name] for name in names} == {name: result[name] for name in names}

    def test_its_session_cannot_write(self, sessions: Sessions) -> None:
        with sessions() as db:
            bound_statements(db, read_only=True)
            with pytest.raises(InternalError, match="read-only transaction"):
                db.execute(text("DELETE FROM series_aggregate"))


class TestRestore:
    @pytest.fixture
    def repaired(self, sessions: Sessions, seeding: Session) -> tuple[UUID, list[str], list[str]]:
        """A repaired source, and all rows before and after the repair."""
        source_id = seed_wrong_days(seeding)
        before = snapshot(sessions)
        repair_series_aggregates()
        return source_id, before, snapshot(sessions)

    def test_brings_back_exactly_the_old_rows(
        self, sessions: Sessions, repaired: tuple[UUID, list[str], list[str]], capsys: pytest.CaptureFixture[str]
    ) -> None:
        _, before, after = repaired
        assert before != after

        _script.restore(dry_run=True)
        assert "Would restore daily totals: 4 restored, 0 skipped" in capsys.readouterr().out
        assert snapshot(sessions) == after

        _script.restore(dry_run=False)
        assert "Restored daily totals: 4 restored, 0 skipped" in capsys.readouterr().out
        assert snapshot(sessions) == before
        assert all(restored for *_, restored in copies(sessions).values())

        _script.restore(dry_run=False)
        assert "Restored daily totals: 0 restored, 0 skipped" in capsys.readouterr().out
        assert snapshot(sessions) == before

    def test_brings_back_the_old_rows_in_another_time_zone(
        self, sessions: Sessions, repaired: tuple[UUID, list[str], list[str]], mocker: MockerFixture
    ) -> None:
        """The copies hold their timestamps in the time zone of the session that made them."""
        _, before, _ = repaired

        def bound_elsewhere(db: Session, read_only: bool = False) -> None:
            bound_statements(db, read_only)
            db.connection().exec_driver_sql("SET SESSION TIME ZONE 'Asia/Kolkata'")
            db.commit()

        mocker.patch.object(_script, "bound_statements", side_effect=bound_elsewhere)
        # Keep that one connection, or the setting would go with it.
        own = create_engine(sessions.kw["bind"].url, pool_size=1, max_overflow=0)
        mocker.patch.object(_script, "SessionLocal", sessionmaker(autoflush=False, bind=own))

        done = _script.restore(dry_run=False)
        own.dispose()

        assert done["restored"] == 4
        assert snapshot(sessions) == before

    @pytest.mark.parametrize("new_data", ["rolled up", "queued", "not queued"])
    def test_skips_a_day_with_a_new_sample(
        self,
        sessions: Sessions,
        seeding: Session,
        repaired: tuple[UUID, list[str], list[str]],
        new_data: str,
    ) -> None:
        source_id, before, after = repaired
        add_samples(seeding, source_id, {at(21): 900})
        if new_data == "queued":
            rollup_queue.mark_dirty_days(seeding, [(source_id, DAY)])
        elif new_data == "rolled up":
            SeriesRollupRepository().recalculate_days(seeding, source_id, [DAY])
        seeding.commit()
        current = snapshot(sessions)

        done = _script.restore(dry_run=False)

        # Only a queued day is skipped whole: the new sample says nothing about the heart rate.
        skipped = 2 if new_data == "queued" else 1
        assert (done["restored"], done["skipped"]) == (4 - skipped, skipped)
        steps, heart_rate = get_series_type_id(STEPS), get_series_type_id(HEART_RATE)
        with sessions() as db:
            assert db.query(SeriesAggregateRepair).filter_by(restored_at=None).count() == skipped
        restored = {key for key, (*_, is_restored) in copies(sessions).items() if is_restored}
        assert restored == {(steps, BEFORE), (heart_rate, BEFORE)} | (
            set() if new_data == "queued" else {(heart_rate, DAY)}
        )

        def of(rows: list[str], type_id: int, day: date) -> list[dict]:
            return [
                row
                for row in map(json.loads, rows)
                if row["series_type_definition_id"] == type_id
                and local_date(datetime.fromisoformat(row["period_start"]), row["zone_offset"]) == day
            ]

        now = snapshot(sessions)
        for type_id in (steps, heart_rate):
            for day in (BEFORE - timedelta(days=1), BEFORE, DAY, AFTER):
                expected = before if (type_id, day) in restored else current
                assert of(now, type_id, day) == of(expected, type_id, day)

    def test_skips_a_row_recalculated_since_from_as_many_samples(
        self, sessions: Sessions, seeding: Session, repaired: tuple[UUID, list[str], list[str]]
    ) -> None:
        source_id, _, _ = repaired
        seeding.query(SeriesSample).filter_by(data_source_id=source_id, recorded_at=at(12)).update({"value": 401})
        SeriesRollupRepository().recalculate_days(seeding, source_id, [DAY])
        seeding.commit()

        done = _script.restore(dry_run=False)

        assert (done["restored"], done["skipped"]) == (3, 1)
        with sessions() as db:
            steps = get_series_type_id(STEPS)
            assert rows_of(db, source_id)[(steps, DAY)] == samples_of(db, source_id)[(steps, DAY)]

    @pytest.mark.parametrize("change", ["sample", "row"])
    def test_a_deleted_row_stays_deleted_once_its_day_has_data(
        self, sessions: Sessions, seeding: Session, repaired: tuple[UUID, list[str], list[str]], change: str
    ) -> None:
        source_id, _, _ = repaired
        if change == "sample":
            add_samples(seeding, source_id, {at(14): 66}, series_type=HEART_RATE)
        else:
            # Another key of the same day.
            add_row(seeding, source_id, DAY, [66], "+02:00", HEART_RATE)

        assert _script.restore(dry_run=False)["skipped"] == 1

        assert copies(sessions)[(get_series_type_id(HEART_RATE), DAY)] == (True, False, False)

    def test_skips_a_detached_source(
        self, sessions: Sessions, seeding: Session, repaired: tuple[UUID, list[str], list[str]]
    ) -> None:
        source_id, _, after = repaired
        seeding.query(DataSource).filter_by(id=source_id).update({"user_id": None})
        seeding.commit()

        assert _script.restore(dry_run=False)["skipped"] == 4

        assert snapshot(sessions) == after

    @pytest.mark.parametrize("dry_run", [True, False])
    def test_refuses_before_the_repair_is_done(self, sessions: Sessions, dry_run: bool) -> None:
        with pytest.raises(SystemExit, match="not finished yet"):
            _script.restore(dry_run)
        assert get_redis_client().get(LOCK_KEY) is None

    def test_refuses_during_a_run(self, sessions: Sessions) -> None:
        get_redis_client().set(LOCK_KEY, "1")
        with pytest.raises(SystemExit, match="in progress"):
            _script.restore(dry_run=False)

    def test_stops_while_the_rollup_runs(
        self, sessions: Sessions, repaired: tuple[UUID, list[str], list[str]], mocker: MockerFixture
    ) -> None:
        _, before, after = repaired
        mocker.patch.object(series_aggregate_repair, "LOCK_WAIT_SECONDS", 0)
        token = rollup_queue.take_lock()
        assert token is not None
        with pytest.raises(SystemExit, match="a lock was not free"):
            _script.restore(dry_run=False)
        assert snapshot(sessions) == after

        rollup_queue.release_lock(token)
        _script.restore(dry_run=False)
        assert snapshot(sessions) == before

    def test_queues_the_days_put_back_for_the_merge(
        self, sessions: Sessions, repaired: tuple[UUID, list[str], list[str]], mocker: MockerFixture
    ) -> None:
        source_id, before, after = repaired
        mocker.patch.object(settings, "reconcile_enabled", True)
        with sessions() as db:
            user_id = db.query(DataSource.user_id).filter_by(id=source_id).scalar()
        down = mocker.patch.object(rollup_queue, "queue_reconcile_days", side_effect=ConnectionError)
        assert _script.restore(dry_run=False)["failed"] == 1
        assert snapshot(sessions) == after

        mocker.stop(down)
        _script.restore(dry_run=False)
        assert snapshot(sessions) == before
        queued = rollup_queue.pop_reconcile_days(100)
        assert (user_id, DAY) in queued
        assert {user for user, _ in queued} == {user_id}

    def test_puts_nothing_back_once_the_rollup_lock_is_lost(
        self, sessions: Sessions, repaired: tuple[UUID, list[str], list[str]], mocker: MockerFixture
    ) -> None:
        _, before, after = repaired
        real = series_aggregate_repair._repo.restore
        total = len(copies(sessions))
        calls: list[UUID] = []

        def lose(db: Session, copy_id: UUID) -> bool:
            restored = real(db, copy_id)
            calls.append(copy_id)
            # After the last one, so only the check before the commit can see it.
            if len(calls) == total:
                get_redis_client().delete(rollup_queue.LOCK_KEY)
            return restored

        lost = mocker.patch.object(series_aggregate_repair._repo, "restore", side_effect=lose)
        with pytest.raises(SystemExit, match="a lock was not free"):
            _script.restore(dry_run=False)
        assert snapshot(sessions) == after

        mocker.stop(lost)
        _script.restore(dry_run=False)
        assert snapshot(sessions) == before


def test_the_script_queues_the_task_until_it_is_done(
    sessions: Sessions, seeding: Session, mocker: MockerFixture
) -> None:
    mocker.patch.object(_script, "create_celery")
    delay: Callable[..., Any] = mocker.patch.object(_script.repair_series_aggregates, "delay")
    _script.queue()
    DataMigrationRepository().mark_completed(seeding, MIGRATION)
    seeding.commit()
    _script.queue()
    delay.assert_called_once_with()  # ty: ignore[unresolved-attribute]
