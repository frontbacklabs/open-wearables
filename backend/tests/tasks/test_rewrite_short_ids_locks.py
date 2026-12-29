"""The short id rewrite against syncs that hold sample locks (fork, AGENTS.md rule 53).

The ``db`` fixture turns commits into savepoints, so these tests use independent real transactions.
"""

import json
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from threading import Thread
from typing import Any
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from app import database
from app.integrations.celery.tasks import process_sdk_upload_task, webhook_push_task
from app.integrations.celery.tasks import rewrite_series_short_ids_task as task
from app.integrations.redis_client import get_redis_client
from app.models import SeriesSample, User
from app.repositories import series_short_id_repository as repository
from app.repositories.data_migration_repository import DataMigrationRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.data_source_repository import DataSourceIdentity, DataSourceRepository, SourceDetails
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.services.timeseries_service import TimeSeriesService
from tests import factories
from tests.factories import UserConnectionFactory, UserFactory

START = datetime(2026, 3, 1, 10, tzinfo=UTC)
HEART_RATE, STEPS = SeriesType.heart_rate, SeriesType.steps
# Past PostgreSQL's deadlock_timeout of 1 s: a rewrite that waited this long is not the one a deadlock picks.
REWRITE_HEAD_START = 1.5

type Sessions = sessionmaker[Session]


@pytest.fixture
def sessions(engine: Engine, mocker: MockerFixture) -> Generator[Sessions]:
    """Sessions that really commit, for the test, its factories and the tasks."""
    own = create_engine(engine.url)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=own)
    for module in (task, webhook_push_task, process_sdk_upload_task):
        mocker.patch.object(module, "SessionLocal", session_factory)
    with session_factory() as seeding:
        token = factories.session_provider.set(lambda: seeding)
        factories.BaseFactory.reset_session()
        try:
            yield session_factory
        finally:
            seeding.rollback()
            factories.session_provider.reset(token)
            factories.BaseFactory.reset_session()
            with own.begin() as conn:
                conn.execute(text('TRUNCATE "user", developer, provider_priority, data_source CASCADE'))
                conn.execute(
                    text("DELETE FROM data_migration WHERE name IN (:done, :started)"),
                    {"done": task.MIGRATION, "started": task.STARTED},
                )
            own.dispose()


@pytest.fixture(autouse=True)
def queued(mocker: MockerFixture) -> MagicMock:
    mocker.patch.object(task, "BATCH_ROWS", 2)
    mocker.patch.object(task, "REST_PER_BATCH", 0)
    return mocker.patch.object(task.rewrite_series_short_ids, "apply_async")


@pytest.fixture
def user(sessions: Sessions) -> User:
    user = UserFactory()
    factories.get_factory_session().commit()
    return user


def write(db: Session, user: User, series_type: SeriesType, value: int, count: int = 3) -> None:
    samples = [
        TimeSeriesSampleCreate(
            user_id=user.id,
            source="oura",
            recorded_at=START + timedelta(minutes=n),
            value=value + n,
            series_type=series_type,
        )
        for n in range(count)
    ]
    DataPointSeriesRepository(SeriesSample).bulk_create(db, samples)


def store_before_short_ids(sessions: Sessions, user: User) -> None:
    with sessions() as db:
        write(db, user, HEART_RATE, 60)
        write(db, user, STEPS, 100)
        db.commit()
    strip_short_ids(sessions)


def strip_short_ids(sessions: Sessions) -> None:
    """Leave the stored samples as rows written before the release are."""
    with sessions() as db:
        db.execute(text("UPDATE series_sample SET user_short_id = NULL, source_short_id = NULL, type_short_id = NULL"))
        db.commit()


def values(sessions: Sessions) -> dict[str, list[float]]:
    """The stored values in time order, per series type."""
    with sessions() as db:
        rows = db.execute(
            text("""
                SELECT t.code, array_agg(s.value::float ORDER BY s.recorded_at)
                FROM series_sample s JOIN series_type_definition t ON t.id = s.series_type_definition_id
                GROUP BY t.code
            """)
        ).all()
    return {code: stored for code, stored in rows}


def without_right_short_ids(sessions: Sessions) -> int:
    with sessions() as db:
        return db.execute(
            text("""
                SELECT count(*) FROM series_sample s
                JOIN data_source d ON d.id = s.data_source_id JOIN "user" u ON u.id = d.user_id
                WHERE (s.user_short_id, s.source_short_id, s.type_short_id)
                    IS DISTINCT FROM (u.short_id, d.short_id, s.series_type_definition_id::smallint)
            """)
        ).scalar_one()


def finish_the_rewrite(sessions: Sessions) -> None:
    assert task.rewrite_series_short_ids()["finished"]
    assert without_right_short_ids(sessions) == 0
    with sessions() as db:
        assert DataMigrationRepository().is_completed(db, task.MIGRATION)


class RunningRewrite:
    """Runs the rewrite while a sync holds the locks of its first round. One that waits for them stays waiting."""

    def __init__(self) -> None:
        self.results: list[dict] = []
        self.thread = Thread(target=lambda: self.results.append(task.rewrite_series_short_ids()))

    def start(self) -> None:
        self.thread.start()
        self.thread.join(REWRITE_HEAD_START)

    def result(self) -> dict:
        self.thread.join(20)
        return self.results[0]


def rewrite_after_first(mocker: MockerFixture, method: str) -> RunningRewrite:
    """Start the rewrite once the sync's first call of this repository method took its locks. One batch covers the
    source, so a rewrite that waits holds the locks of the earlier keys the sync needs next."""
    mocker.patch.object(task, "BATCH_ROWS", 100)
    rewrite = RunningRewrite()
    original: Callable[..., Any] = getattr(DataPointSeriesRepository, method)

    def then_rewrite(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        if rewrite.thread.ident is None:
            rewrite.start()
        return result

    mocker.patch.object(DataPointSeriesRepository, method, then_rewrite)
    return rewrite


def test_a_sync_that_locks_earlier_keys_later_commits(sessions: Sessions, user: User) -> None:
    store_before_short_ids(sessions, user)
    assert get_series_type_id(HEART_RATE) < get_series_type_id(STEPS)
    rewrite = RunningRewrite()
    with sessions() as sync:
        write(sync, user, STEPS, 200)
        rewrite.start()
        write(sync, user, HEART_RATE, 70)
        sync.commit()

    assert not rewrite.result()["finished"]
    assert values(sessions) == {"heart_rate": [70, 71, 72], "steps": [200, 201, 202]}
    finish_the_rewrite(sessions)


def test_a_locked_sample_fails_the_batch_at_once_and_keeps_the_checkpoint(sessions: Sessions, user: User) -> None:
    store_before_short_ids(sessions, user)
    with sessions() as sync:
        write(sync, user, STEPS, 200)  # locks the last 3 of 6 samples; batches of 2, so the second one meets it
        began = time.monotonic()
        result = task.rewrite_series_short_ids()
        waited = time.monotonic() - began
        state = task.RewriteState.loads(get_redis_client().get(task._STATE_KEY))
        assert without_right_short_ids(sessions) == 4
        sync.rollback()

    assert waited < 1
    assert result == {"finished": False, "rows": 2, "failed": 0}
    assert state.key == (get_series_type_id(HEART_RATE), START + timedelta(minutes=1))
    assert (state.attempts, state.parked) == (1, ())
    finish_the_rewrite(sessions)


def test_a_source_that_stays_busy_is_parked_and_finished_later(
    sessions: Sessions, user: User, queued: MagicMock
) -> None:
    store_before_short_ids(sessions, user)
    with sessions() as sync:
        write(sync, user, STEPS, 200)
        results = [task.rewrite_series_short_ids() for _ in range(2 * task.ATTEMPTS)]
        # Parked, not done: nothing is queued after the last attempt, and beat starts the next run.
        assert results[-1] == {"finished": True, "rows": 2, "failed": 1}
        assert queued.call_count == 2 * task.ATTEMPTS - 1
        assert not DataMigrationRepository().is_completed(sync, task.MIGRATION)
        assert without_right_short_ids(sessions) == 4
        sync.rollback()

    finish_the_rewrite(sessions)


def test_a_garmin_payload_with_several_sample_types_is_saved(
    sessions: Sessions, user: User, mocker: MockerFixture
) -> None:
    UserConnectionFactory(user=user, provider="garmin", provider_user_id="garmin-1", status=ConnectionStatus.ACTIVE)
    factories.get_factory_session().commit()

    def push(steps: int, hrv: int) -> dict[str, Any]:
        common = {"userId": "garmin-1", "startTimeInSeconds": int(START.timestamp()), "startTimeOffsetInSeconds": 0}
        epoch = {"activityType": "WALKING", "intensity": "ACTIVE", "durationInSeconds": 900, "steps": steps}
        payload = {
            "epochs": [{**common, **epoch, "summaryId": "epoch-1"}],
            "hrv": [{**common, "summaryId": "hrv-1", "hrvValues": {"300": hrv, "600": hrv + 1}}],
        }
        return webhook_push_task.process_webhook_push.apply(args=["garmin", payload, "trace"]).get()

    push(100, 40)
    strip_short_ids(sessions)
    rewrite = rewrite_after_first(mocker, "_insert_data_points")

    result = push(200, 50)

    assert result["errors"] == []
    assert not rewrite.result()["finished"]
    assert values(sessions) == {"heart_rate_variability_rmssd": [50, 51], "steps": [200]}
    finish_the_rewrite(sessions)


def test_an_sdk_batch_that_replaces_ranges_is_saved(sessions: Sessions, user: User, mocker: MockerFixture) -> None:
    mocker.patch.object(process_sdk_upload_task.rollup_queue, "roll_up_soon")
    heart_rate, spo2 = "HKQuantityTypeIdentifierHeartRate", "HKQuantityTypeIdentifierOxygenSaturation"

    def upload(added: int, ranges: list[str]) -> dict[str, Any]:
        def record(kind: str, unit: str, minute: int, value: int) -> dict[str, Any]:
            at = (START + timedelta(minutes=minute)).isoformat()
            source = {"appId": "com.example.watch", "deviceModel": "Watch1,1"}
            return {"type": kind, "unit": unit, "value": value, "startDate": at, "endDate": at, "source": source}

        data = {
            "records": [
                record(heart_rate, "count/min", 0, 60 + added),
                record(heart_rate, "count/min", 1, 61 + added),
                record(spo2, "%", 0, 90 + added),
            ],
            "replaceRanges": [
                {"type": kind, "start": START.isoformat(), "end": (START + timedelta(hours=1)).isoformat()}
                for kind in ranges
            ],
        }
        body = {"provider": "apple", "sdkVersion": "0.17.0", "syncTimestamp": START.isoformat(), "data": data}
        return process_sdk_upload_task.process_sdk_upload(json.dumps(body), "application/json", user.id, "apple")

    assert upload(0, [])["status_code"] == 200
    strip_short_ids(sessions)
    rewrite = rewrite_after_first(mocker, "delete_range")

    result = upload(5, [spo2, heart_rate])

    assert (result["status_code"], result["records_saved"]) == (200, 3)
    assert not rewrite.result()["finished"]
    assert values(sessions) == {"heart_rate": [65, 66], "oxygen_saturation": [95]}
    finish_the_rewrite(sessions)


def test_a_sample_updated_before_its_lock_is_filled(sessions: Sessions, user: User, mocker: MockerFixture) -> None:
    """A value-only update that commits after the batch's snapshot, before its locks."""
    store_before_short_ids(sessions, user)
    # The subquery runs once, after the snapshot and before the first lock
    slow = repository._FILL_REST.text.replace(
        "AND user_short_id IS NULL\n        ORDER",
        "AND user_short_id IS NULL AND (SELECT pg_sleep(1)) IS NOT NULL\n        ORDER",
    )
    assert slow != repository._FILL_REST.text
    mocker.patch.object(repository, "_FILL_REST", text(slow))
    mocker.patch.object(task, "BATCH_ROWS", 100)
    rewrite = RunningRewrite()
    rewrite.thread.start()
    time.sleep(0.5)
    with sessions() as sync:
        sync.execute(text("UPDATE series_sample SET value = value + 1 WHERE recorded_at = :at"), {"at": START})
        sync.commit()

    assert rewrite.result() == {"finished": True, "rows": 6, "failed": 0}
    assert values(sessions) == {"heart_rate": [61, 61, 62], "steps": [101, 101, 102]}
    assert without_right_short_ids(sessions) == 0


def ensure_source(db: Session, user: User, source: str, version: str | None = None) -> None:
    identity = DataSourceIdentity(user.id, None, source, None, None)
    details = SourceDetails(software_version=version)
    DataSourceRepository().batch_ensure_data_sources(db, ProviderName(source), None, {identity: details})


def update_source_then_create_another(db: Session, user: User) -> None:
    ensure_source(db, user, "garmin", "2.0")
    identity = DataSourceIdentity(user.id, "Watch 2", "garmin", None, None)
    DataSourceRepository().batch_ensure_data_sources(db, ProviderName.GARMIN, None, {identity: SourceDetails()})


@pytest.mark.parametrize(
    ("known", "second", "third"),
    [
        pytest.param(
            False, partial(ensure_source, source="garmin"), partial(ensure_source, source="garmin"), id="create"
        ),
        pytest.param(
            True, update_source_then_create_another, partial(ensure_source, source="garmin", version="3.0"), id="update"
        ),
        pytest.param(
            False,
            partial(ensure_source, source="garmin"),
            lambda db, user: TimeSeriesService.lock_replacement(db, user.id, ProviderName.GARMIN),
            id="replace",
        ),
    ],
)
def test_batches_of_a_second_provider_wait_for_the_first_ones_sync(
    sessions: Sessions,
    user: User,
    known: bool,
    second: Callable[[Session, User], None],
    third: Callable[[Session, User], None],
) -> None:
    """The second batch waits for the user's row, the third for the second. Neither is cancelled at the default
    statement timeout, which the rest of both syncs keeps."""
    if known:
        with sessions() as db:
            ensure_source(db, user, "garmin", "1.0")
            db.commit()
    errors: list[Exception] = []
    timeouts: list[str] = []

    def run(sync: Callable[[Session, User], None]) -> None:
        with sessions() as db:
            db.execute(text("SET LOCAL statement_timeout = '500ms'"))
            try:
                sync(db, user)
                timeouts.append(db.execute(text("SHOW statement_timeout")).scalar_one())
                db.commit()
            except Exception as error:
                errors.append(error)

    with sessions() as first:
        ensure_source(first, user, "oura")
        threads = [Thread(target=run, args=(sync,)) for sync in (second, third)]
        for thread in threads:
            thread.start()
            time.sleep(1)
        alive = [thread.is_alive() for thread in threads]
        first.commit()
    for thread in threads:
        thread.join(timeout=10)
    assert errors == []
    assert alive == [True, True]
    assert timeouts == ["500ms", "500ms"]


def test_a_sync_in_a_request_keeps_the_default_timeout(sessions: Sessions, user: User, mocker: MockerFixture) -> None:
    """Waiting for the other sync would hold an API thread and a pooled connection."""
    mocker.patch.object(database, "SessionLocal", sessions)
    errors: list[Exception] = []

    def request() -> None:
        try:
            with contextmanager(database._get_db_dependency)() as db:
                db.execute(text("SET LOCAL statement_timeout = '500ms'"))
                ensure_source(db, user, "garmin")
        except Exception as error:
            errors.append(error)

    with sessions() as first:
        ensure_source(first, user, "oura")
        thread = Thread(target=request)
        thread.start()
        thread.join(timeout=10)
        waited = thread.is_alive()
        first.commit()
    thread.join(timeout=10)
    assert not waited
    assert [type(error) for error in errors] == [OperationalError]
    assert "statement timeout" in str(errors[0])
