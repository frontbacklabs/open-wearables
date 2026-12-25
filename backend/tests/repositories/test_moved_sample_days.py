"""A re-sent sample whose new zone_offset puts it on another local day: the day it left is recalculated too."""

from collections.abc import Generator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from time import monotonic, sleep
from typing import Any
from uuid import UUID, uuid4

import pytest
from pytest_mock import MockerFixture
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool

from app.integrations.rollup_queue import mark_source_deleted_before, pop_dirty_days
from app.models import DataSource, ProviderPriority, SeriesAggregate, SeriesSample, User
from app.models.archival_setting import ArchivalSetting
from app.repositories.data_point_series_repository import (
    _LOCK_MOVING_DAYS,
    _MOVING_SOURCES,
    DataPointSeriesRepository,
)
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.series_aggregate_repository import LOCAL_DAY
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.schemas.enums import ComputedBy, ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import CalendarPeriod, TimeSeriesSampleCreate
from app.services.archival_service import archival_service
from app.services.timeseries_service import timeseries_service
from tests.factories import UserFactory

DAY = date(2026, 3, 10)
BEFORE, AFTER = DAY - timedelta(days=1), DAY + timedelta(days=1)
# UTC hour: steps. At -04:00 the first three are still on the previous day.
STEPS = {1: 100, 2: 200, 3: 300, 12: 400, 20: 500}
OURS = ComputedBy.OPEN_WEARABLES


@pytest.fixture(autouse=True)
def archival_setting(db: Session) -> ArchivalSetting:
    setting = db.merge(ArchivalSetting(id=1, rollup_enabled=True, delete_after_days=None))
    db.commit()
    return setting


@pytest.fixture
def user_id() -> str:
    return UserFactory().id


@pytest.fixture
def repo() -> DataPointSeriesRepository:
    return DataPointSeriesRepository(SeriesSample)


def _sample(
    user_id: str,
    hour: int,
    value: int,
    offset: str | None,
    series_type: SeriesType = SeriesType.steps,
    provider: ProviderName = ProviderName.APPLE,
) -> TimeSeriesSampleCreate:
    return TimeSeriesSampleCreate(
        user_id=user_id,
        provider=provider.value,
        source="made-up-app",
        device_model="Test Watch",
        recorded_at=datetime(DAY.year, DAY.month, DAY.day, hour, tzinfo=timezone.utc),
        zone_offset=offset,
        value=value,
        series_type=series_type,
    )


def _steps(user_id: str, offset: str | None, *hours: int) -> list[TimeSeriesSampleCreate]:
    return [_sample(user_id, hour, STEPS[hour], offset) for hour in hours or STEPS]


def _import(db: Session, repo: DataPointSeriesRepository, samples: list[TimeSeriesSampleCreate]) -> None:
    repo.bulk_create(db, samples)
    db.commit()


def _roll_up(db: Session) -> None:
    archival_service.roll_up_queued_days(db, reconcile=False)


def _rows(
    db: Session, series_type: SeriesType = SeriesType.steps, computed_by: ComputedBy = OURS
) -> dict[date, tuple[Decimal | None, int]]:
    """Per local day, the stored day row's sum and sample count."""
    rows = db.query(LOCAL_DAY, SeriesAggregate.sum, SeriesAggregate.count).filter(
        SeriesAggregate.series_type_definition_id == get_series_type_id(series_type),
        SeriesAggregate.computed_by == computed_by,
    )
    return {day: (total, count) for day, total, count in rows}


def _source(db: Session, user_id: str) -> UUID:
    return db.query(DataSource.id).filter(DataSource.user_id == user_id).scalar()


@contextmanager
def _statements(engine: Engine) -> Generator[list[str]]:
    seen: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        seen.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", record)


def _locks(statements: list[str]) -> list[str]:
    return [s for s in statements if "pg_advisory" in s or "FOR UPDATE" in s]


class TestMovedSamples:
    # Garmin's importer has no writer lock, COROS and the SDK's do.
    @pytest.mark.parametrize("provider", [ProviderName.APPLE, ProviderName.COROS, ProviderName.GARMIN])
    def test_both_days_match_their_samples(
        self, db: Session, repo: DataPointSeriesRepository, user_id: str, provider: ProviderName
    ) -> None:
        _import(db, repo, [_sample(user_id, h, v, "+00:00", provider=provider) for h, v in STEPS.items()])
        _roll_up(db)
        assert _rows(db) == {DAY: (1500, 5)}

        _import(db, repo, [_sample(user_id, h, v, "-04:00", provider=provider) for h, v in STEPS.items()])
        _roll_up(db)

        assert _rows(db) == {BEFORE: (600, 3), DAY: (900, 2)}

    def test_two_batches_with_a_rollup_between_later_samples_first(
        self, db: Session, repo: DataPointSeriesRepository, user_id: str
    ) -> None:
        _import(db, repo, _steps(user_id, "+00:00"))
        _roll_up(db)

        _import(db, repo, _steps(user_id, "-04:00", 12, 20))
        _roll_up(db)
        assert _rows(db) == {DAY: (1500, 5)}

        _import(db, repo, _steps(user_id, "-04:00", 1, 2, 3))
        _roll_up(db)

        assert _rows(db) == {BEFORE: (600, 3), DAY: (900, 2)}

    def test_a_positive_offset_moves_samples_to_the_next_day(
        self, db: Session, repo: DataPointSeriesRepository, user_id: str
    ) -> None:
        _import(db, repo, _steps(user_id, "+00:00"))
        _roll_up(db)

        # Only the sample that moves: nothing else queues the day it left.
        _import(db, repo, _steps(user_id, "+05:30", 20))
        _roll_up(db)

        assert _rows(db) == {DAY: (1000, 4), AFTER: (500, 1)}

    def test_a_missing_offset_counts_as_utc(self, db: Session, repo: DataPointSeriesRepository, user_id: str) -> None:
        _import(db, repo, _steps(user_id, None))
        _roll_up(db)

        _import(db, repo, _steps(user_id, "-04:00", 1))
        _roll_up(db)

        assert _rows(db) == {BEFORE: (100, 1), DAY: (1400, 4)}


class TestEmptiedDays:
    def _heart_rate(self, user_id: str, offset: str) -> TimeSeriesSampleCreate:
        return _sample(user_id, 1, 60, offset, SeriesType.heart_rate)

    def test_only_the_computed_row_of_the_emptied_type_goes(
        self, db: Session, repo: DataPointSeriesRepository, user_id: str
    ) -> None:
        provider_day = self._heart_rate(user_id, "+00:00").model_copy(update={"period": CalendarPeriod.of_date(DAY)})
        _import(db, repo, [self._heart_rate(user_id, "+00:00"), provider_day, *_steps(user_id, "+00:00", 1, 12)])
        _roll_up(db)
        assert set(_rows(db, SeriesType.heart_rate)) == {DAY}

        _import(db, repo, [self._heart_rate(user_id, "-04:00"), *_steps(user_id, "-04:00", 1)])
        assert _rows(db, SeriesType.heart_rate) == {}
        _roll_up(db)

        assert set(_rows(db, SeriesType.heart_rate)) == {BEFORE}
        assert set(_rows(db, SeriesType.heart_rate, ComputedBy.PROVIDER)) == {DAY}
        assert _rows(db) == {BEFORE: (100, 1), DAY: (400, 1)}

    @pytest.mark.parametrize("cutoff", [DAY, AFTER])
    @pytest.mark.parametrize("scope", ["global", "source"])
    def test_a_day_retention_deleted_keeps_its_row(
        self,
        db: Session,
        repo: DataPointSeriesRepository,
        user_id: str,
        archival_setting: ArchivalSetting,
        scope: str,
        cutoff: date,
    ) -> None:
        _import(db, repo, _steps(user_id, "+00:00", 1, 2))
        _roll_up(db)
        if scope == "global":
            archival_setting.deleted_before = cutoff
            db.commit()
        else:
            mark_source_deleted_before(_source(db, user_id), cutoff)

        _import(db, repo, _steps(user_id, "-04:00", 1, 2))

        # The cutoff is the first day retention has not deleted.
        assert _rows(db) == ({DAY: (300, 2)} if cutoff == AFTER else {})

    def test_an_unreadable_source_mark_keeps_the_row_and_the_import(
        self, db: Session, repo: DataPointSeriesRepository, user_id: str, mocker: MockerFixture
    ) -> None:
        _import(db, repo, _steps(user_id, "+00:00", 1))
        _roll_up(db)
        mocker.patch("app.integrations.rollup_queue.source_deleted_before", side_effect=ConnectionError)
        logger = mocker.patch("app.repositories.data_point_series_repository.logger")

        _import(db, repo, _steps(user_id, "-04:00", 1))

        assert _rows(db) == {DAY: (100, 1)}
        assert db.query(SeriesSample.zone_offset).scalar() == "-04:00"
        assert {day for _, day in pop_dirty_days(10)} == {BEFORE, DAY}
        assert isinstance(logger.error.call_args.kwargs["exc_info"], ConnectionError)

    def test_range_replacement_still_fails_on_an_unreadable_mark(self, db: Session, mocker: MockerFixture) -> None:
        mocker.patch("app.integrations.rollup_queue.source_deleted_before", side_effect=ConnectionError)

        with pytest.raises(ConnectionError):
            timeseries_service.delete_emptied_day_aggregates(db, SeriesType.steps, {(uuid4(), DAY)})


class TestNothingMoves:
    @pytest.mark.parametrize(
        ("stored", "value", "offset"),
        [("-04:00", 400, "-04:00"), ("-04:00", 450, "-04:00"), (None, 400, "+00:00"), ("+00:00", 400, "-04:00")],
        ids=["unchanged", "value-only", "null-to-utc", "offset-within-the-day"],
    )
    def test_only_the_incoming_day_is_queued_and_nothing_is_locked(
        self,
        db: Session,
        engine: Engine,
        repo: DataPointSeriesRepository,
        user_id: str,
        stored: str | None,
        value: int,
        offset: str,
    ) -> None:
        _import(db, repo, [_sample(user_id, 12, 400, stored)])
        _roll_up(db)

        with _statements(engine) as statements:
            _import(db, repo, [_sample(user_id, 12, value, offset)])

        assert any("series_sample_staging staged" in s for s in statements)
        assert _locks(statements) == []
        assert pop_dirty_days(10) == [(_source(db, user_id), DAY)]

    @pytest.mark.parametrize(("provider", "advisory"), [(ProviderName.APPLE, 1), (ProviderName.GARMIN, 0)])
    def test_a_move_locks_the_writer_then_the_rows_then_merges(
        self,
        db: Session,
        engine: Engine,
        repo: DataPointSeriesRepository,
        user_id: str,
        provider: ProviderName,
        advisory: int,
    ) -> None:
        _import(db, repo, [_sample(user_id, 1, 100, "+00:00", provider=provider)])

        with _statements(engine) as statements:
            _import(db, repo, [_sample(user_id, 1, 100, "-04:00", provider=provider)])

        locks = _locks(statements)
        assert ["pg_advisory" in s for s in locks] == [True] * advisory + [False]


def test_the_lookup_probes_the_unique_index(db: Session, repo: DataPointSeriesRepository, user_id: str) -> None:
    repo.bulk_create(db, _steps(user_id, "+00:00"))  # its staged rows stay until the commit
    # A handful of rows would be scanned whole.
    db.execute(text("SET LOCAL enable_seqscan = off"))

    for query in (_MOVING_SOURCES, _LOCK_MOVING_DAYS):
        plan = "\n".join(db.execute(text(f"EXPLAIN {query.text}")).scalars())
        assert "Nested Loop" in plan
        assert "uq_series_sample_source_type_time" in plan


@contextmanager
def _committed_user(shared: Engine) -> Generator[tuple[Engine, str]]:
    """A user in real transactions (the db fixture wraps commits in savepoints), on connections of their own: idle
    ones left in the shared pool change which backend another test's session gets after a commit."""
    engine = create_engine(shared.url, poolclass=NullPool)
    user_id = f"race-{uuid4()}"
    with Session(engine) as db:
        had_priority = db.query(ProviderPriority).filter_by(provider=ProviderName.APPLE).first() is not None
        db.add(User(id=user_id))
        db.commit()
    try:
        yield engine, user_id
    finally:
        with Session(engine) as db:
            db.query(User).filter(User.id == user_id).delete()
            if not had_priority:
                db.query(ProviderPriority).filter_by(provider=ProviderName.APPLE).delete()
            db.commit()


def _pid(db: Session) -> int:
    return db.execute(text("SELECT pg_backend_pid()")).scalar_one()


def _wait_until_blocked(db: Session, pids: list[int]) -> None:
    """Until the backend named in ``pids``, once it is, waits for a lock ``db`` holds."""
    blocked = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))")
    deadline = monotonic() + 4
    while not (pids and db.scalar(blocked, {"pid": pids[0]})):
        assert monotonic() < deadline, "the other upload never waited"
        sleep(0.01)


def test_a_sample_changed_while_waiting_for_the_rollup_leaves_its_latest_day(engine: Engine) -> None:
    """The writer holding the lock moves the sample on and rolls that day up: that is the day it leaves."""
    repo = DataPointSeriesRepository(SeriesSample)
    pids: list[int] = []

    def resend(own: Engine, user_id: str) -> None:
        with Session(own) as writer:
            pids.append(_pid(writer))
            _import(writer, repo, [_sample(user_id, 11, 100, "-12:00")])

    with _committed_user(engine) as (own, user_id), ThreadPoolExecutor(1) as pool, Session(own) as db:
        _import(db, repo, [_sample(user_id, 11, 100, "+00:00")])
        source_id = _source(db, user_id)
        pop_dirty_days(10)

        DataSourceRepository.lock_users(db, ProviderName.APPLE, {user_id})
        worker = pool.submit(resend, own, user_id)
        _wait_until_blocked(db, pids)
        db.execute(
            text("UPDATE series_sample SET zone_offset = '+13:00' WHERE data_source_id = :id"), {"id": source_id}
        )
        SeriesRollupRepository().roll_up(db, source_id, [AFTER])
        assert set(_rows(db)) == {AFTER}
        db.commit()
        worker.result(timeout=5)

        assert _rows(db) == {}
        db.commit()
        assert set(pop_dirty_days(10)) == {(source_id, BEFORE), (source_id, AFTER)}


def test_an_upload_that_moves_nothing_cannot_deadlock_with_one_that_does(engine: Engine, mocker: MockerFixture) -> None:
    """Both re-send 01:00 and 02:00. Only 02:00 moves, and only in the first upload, which locks before it merges."""
    moving, staying = DataPointSeriesRepository(SeriesSample), DataPointSeriesRepository(SeriesSample)
    lock_moving_samples = moving._lock_moving_samples
    pids: list[int] = []

    def resend(own: Engine, user_id: str) -> None:
        with Session(own) as writer:
            pids.append(_pid(writer))
            _import(writer, staying, [_sample(user_id, 1, 110, "+00:00"), _sample(user_id, 2, 220, "+00:00")])

    with _committed_user(engine) as (own, user_id), ThreadPoolExecutor(1) as pool, Session(own) as db:
        _import(db, moving, _steps(user_id, "+00:00", 1, 2))
        source_id = _source(db, user_id)
        SeriesRollupRepository().roll_up(db, source_id, [DAY])
        db.commit()
        pop_dirty_days(10)
        workers: list[Future[None]] = []

        def lock_then_let_the_other_upload_in(session: Session) -> dict[int, set[tuple[UUID, date]]]:
            left_days = lock_moving_samples(session)
            workers.append(pool.submit(resend, own, user_id))
            _wait_until_blocked(session, pids)
            return left_days

        mocker.patch.object(moving, "_lock_moving_samples", side_effect=lock_then_let_the_other_upload_in)
        _import(db, moving, [_sample(user_id, 1, 100, "+00:00"), _sample(user_id, 2, 200, "-04:00")])
        workers[0].result(timeout=5)

        # The waiting upload merges last, so its samples stand.
        stored = db.query(SeriesSample.recorded_at, SeriesSample.zone_offset, SeriesSample.value)
        assert [
            (at.astimezone(timezone.utc).hour, *rest) for at, *rest in stored.order_by(SeriesSample.recorded_at)
        ] == [
            (1, "+00:00", 110),
            (2, "+00:00", 220),
        ]
        queued = pop_dirty_days(10)
        assert set(queued) == {(source_id, BEFORE), (source_id, DAY)}
        SeriesRollupRepository().roll_up(db, source_id, [day for _, day in queued])
        assert _rows(db) == {DAY: (330, 2)}
        db.commit()
