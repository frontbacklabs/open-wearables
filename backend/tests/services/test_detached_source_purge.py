"""Deleting a provider's data or a user detaches the data sources; the purge erases them in committed batches.

The ``db`` fixture turns commits into savepoints, so these tests use independent real transactions.
"""

from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from anyio.from_thread import BlockingPortal
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from app.constants.celery_tasks import CeleryTask
from app.database import _get_db_dependency
from app.integrations import rollup_queue
from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks import purge_detached_sources_task
from app.main import api
from app.models import (
    DataPointSeriesArchive,
    DataSource,
    DataTypeCoverage,
    EventRecord,
    EventRecordAggregate,
    HealthScore,
    SampleOwner,
    SeriesAggregate,
    SeriesAggregateRepair,
    SeriesSample,
    SeriesSampleBackup,
    User,
    UserConnection,
    WorkoutDetails,
)
from app.repositories import detached_sources
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.data_source_repository import DataSourceIdentity, DataSourceRepository, SourceDetails
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.detached_sources import detached_source_repository
from app.repositories.health_score_repository import HealthScoreRepository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import (
    AggregationMethod,
    ComputedBy,
    HealthScoreCategory,
    PeriodKind,
    ProviderName,
    SeriesType,
    get_series_type_id,
)
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    HealthScoreCreate,
    TimeSeriesSampleCreate,
)
from app.services import detached_source_purge
from app.services.archival_service import archival_service
from app.services.event_record_service import event_record_service
from app.services.providers.factory import ProviderFactory
from app.services.sleep_naps import reclassify_naps
from app.services.user_connection_service import user_connection_service
from app.services.user_service import user_service
from tests import factories
from tests.factories import (
    ApiKeyFactory,
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    HealthScoreFactory,
    UserConnectionFactory,
    UserFactory,
)
from tests.utils import api_key_headers

START = datetime(2026, 2, 1, tzinfo=UTC)
HEART_RATE = get_series_type_id(SeriesType.heart_rate)
LARGE = 250_000
# Every table whose rows hang off a data source, directly or through an event or a sample.
CHILDREN = (
    SeriesSample,
    SampleOwner,
    EventRecord,
    WorkoutDetails,
    EventRecordAggregate,
    SeriesAggregate,
    SeriesAggregateRepair,
    DataPointSeriesArchive,
    SeriesSampleBackup,
    HealthScore,
)

type Sessions = sessionmaker[Session]


@pytest.fixture
def committing_engine(engine: Engine) -> Generator[Engine]:
    """An own pool on the test database: idle connections left in the shared one would change which connection
    other tests get after a commit."""
    own = create_engine(engine.url)
    yield own
    own.dispose()


@pytest.fixture
def sessions(committing_engine: Engine, mocker: MockerFixture) -> Generator[Sessions]:
    """Sessions that really commit, for the test, its factories and the purge task."""
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=committing_engine)
    mocker.patch.object(purge_detached_sources_task, "SessionLocal", session_factory)
    with session_factory() as seeding:
        token = factories.session_provider.set(lambda: seeding)
        factories.BaseFactory.reset_session()
        try:
            yield session_factory
        finally:
            seeding.rollback()
            factories.session_provider.reset(token)
            factories.BaseFactory.reset_session()
            with committing_engine.begin() as conn:
                conn.execute(text('TRUNCATE "user", developer, provider_priority, data_source CASCADE'))


@pytest.fixture
def seeding(sessions: Sessions) -> Session:
    """The session the factories write to; commit it before another session has to see the rows."""
    return factories.get_factory_session()


@pytest.fixture
def send_task(mocker: MockerFixture) -> MagicMock:
    return mocker.patch.object(detached_source_purge.celery_app, "send_task")


@pytest.fixture
def http(sessions: Sessions, _client_portal: BlockingPortal) -> Generator[TestClient]:
    """The API on its own committing session per request, as in production."""

    def request_session() -> Generator[Session]:
        with sessions() as session:
            yield session

    api.dependency_overrides[_get_db_dependency] = request_session
    client = TestClient(api, raise_server_exceptions=False)
    client.portal = _client_portal
    client.headers.update(api_key_headers(ApiKeyFactory().plain_key))
    factories.get_factory_session().commit()
    yield client
    client.close()
    api.dependency_overrides.clear()


def seed_source(user: User, provider: str, **identity: Any) -> UUID:
    """A source with a row in every child table."""
    source = DataSourceFactory(user=user, provider=provider, **identity)
    db = factories.get_factory_session()
    key = {"data_source_id": source.id, "series_type_definition_id": HEART_RATE}
    db.add(SeriesSample(**key, recorded_at=START, value=60))
    db.flush()
    workout = EventRecordFactory(data_source=source, category="workout")
    HealthScoreFactory(user_id=user.id, provider=provider, data_source_id=source.id)
    db.add_all(
        [
            WorkoutDetails(record_id=workout.id),
            SampleOwner(**key, recorded_at=START, owner_id="session"),
            SeriesSampleBackup(**key, id=uuid4(), recorded_at=START, value=60),
            SeriesAggregateRepair(**key, id=uuid4(), local_day=START.date(), before={"count": 1}),
            EventRecordAggregate(
                id=uuid4(),
                record_id=workout.id,
                series_type_definition_id=HEART_RATE,
                avg=60,
                count=1,
                computed_by=ComputedBy.PROVIDER,
            ),
            DataPointSeriesArchive(
                **key,
                id=uuid4(),
                bucket_start_at=START,
                aggregation_type=AggregationMethod.AVG,
                value=60,
                sample_count=1,
            ),
            SeriesAggregate(
                **key,
                id=uuid4(),
                period_kind=PeriodKind.DAY,
                period_start=START,
                period_end=START + timedelta(days=1),
                zone_offset="+00:00",
                computed_by=ComputedBy.PROVIDER,
                count=1,
                avg=60,
            ),
        ]
    )
    db.flush()
    return source.id


def add_samples(db: Session, source_id: UUID, count: int) -> None:
    db.execute(
        text("""
            INSERT INTO series_sample (data_source_id, series_type_definition_id, recorded_at, value)
            SELECT :source, :type, CAST(:start AS timestamptz) + i * interval '1 second', 60
            FROM generate_series(1, :count) i
        """),
        {"source": source_id, "type": HEART_RATE, "start": START, "count": count},
    )


def row_counts(db: Session) -> dict[str, int]:
    return {table.__tablename__: db.query(table).count() for table in CHILDREN}


def sample_count(sessions: Sessions, source_id: UUID) -> int:
    with sessions() as db:
        return db.query(SeriesSample).filter_by(data_source_id=source_id).count()


def owner_of(sessions: Sessions, source_id: UUID) -> str | None:
    with sessions() as db:
        return db.query(DataSource.user_id).filter_by(id=source_id).scalar()


def run_purge() -> None:
    assert purge_detached_sources_task.purge_detached_sources() == {"finished": True}


def detach(sessions: Sessions, user_id: str, provider: ProviderName) -> int:
    with sessions() as db:
        return DataSourceRepository().delete_user_provider_data(db, user_id, provider)


def record_deletes(engine: Engine, deletes: list[tuple[str, int]]) -> Callable[..., None]:
    def record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        words = statement.split()
        if words[:2] == ["DELETE", "FROM"]:
            deletes.append((words[2], cursor.rowcount))

    event.listen(engine, "after_cursor_execute", record)
    return record


@pytest.mark.timeout(180)
@pytest.mark.parametrize("path", ["provider", "user"])
def test_large_source_is_deleted_in_the_background(
    committing_engine: Engine, sessions: Sessions, seeding: Session, http: TestClient, send_task: MagicMock, path: str
) -> None:
    """The request deletes no sample whatever the size of the source; the purge does, a bounded batch at a time."""
    user, other = UserFactory(), UserFactory()
    UserConnectionFactory(user=user, provider="oura", status=ConnectionStatus.ACTIVE, access_token=None)
    large = seed_source(user, "oura")
    other_provider = seed_source(user, "whoop")
    other_user = seed_source(other, "oura")
    add_samples(seeding, large, LARGE)
    before = row_counts(seeding)
    user_id = user.id
    seeding.commit()

    deletes: list[tuple[str, int]] = []
    listener = record_deletes(committing_engine, deletes)
    try:
        url = f"/api/v1/users/{user_id}"
        response = http.delete(f"{url}/connections/oura/data" if path == "provider" else url)
        assert response.status_code == (204 if path == "provider" else 200), response.text
        assert not [table for table, _ in deletes if table == "series_sample"]
        with sessions() as db:
            # Neither did a cascade: only the scores, which name their user themselves, went with the request.
            in_request = {"health_score"}
            assert {t: n for t, n in row_counts(db).items() if t not in in_request} == {
                t: n for t, n in before.items() if t not in in_request
            }
            assert db.query(DataSource).filter_by(user_id=user_id, provider="oura").count() == 0
        send_task.assert_any_call(CeleryTask.PURGE_DETACHED_SOURCES, countdown=0)

        deletes.clear()
        run_purge()
    finally:
        event.remove(committing_engine, "after_cursor_execute", listener)

    survivors = {other_user} | ({other_provider} if path == "provider" else set())
    with sessions() as db:
        assert set(db.scalars(text("SELECT id FROM data_source"))) == survivors
        assert row_counts(db) == {table.__tablename__: len(survivors) for table in CHILDREN}
    samples = [rows for table, rows in deletes if table == "series_sample"]
    assert max(samples) == detached_sources.SAMPLE_BATCH_SIZE == 5_000
    assert sum(samples) == LARGE + (1 if path == "provider" else 2)
    assert max(rows for table, rows in deletes if table != "series_sample") <= detached_sources.CHILD_BATCH_SIZE


def test_committed_batches_survive_a_failure(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    mocker.patch.object(detached_sources, "SAMPLE_BATCH_SIZE", 10)
    user = UserFactory()
    first, second = sorted([seed_source(user, "oura"), seed_source(user, "oura")])
    add_samples(seeding, first, 49)
    seeding.commit()
    assert detach(sessions, user.id, ProviderName.OURA) == 2

    purge_batch = detached_source_repository.purge_batch
    calls = 0

    def fail_third(db: Session, source_id: UUID) -> Any:
        nonlocal calls
        calls += source_id == first
        batch = purge_batch(db, source_id)
        if source_id == first and calls == 3:
            raise RuntimeError("boom")
        return batch

    failing = mocker.patch.object(detached_source_repository, "purge_batch", side_effect=fail_third)
    error = mocker.patch.object(detached_source_purge.logger, "error")
    run_purge()

    assert sample_count(sessions, first) == 30  # two batches stay committed, the failed one is rolled back
    assert owner_of(sessions, second) is None
    with sessions() as db:
        assert db.scalars(text("SELECT id FROM data_source")).all() == [first]  # the next source still went
    error.assert_called_once()
    assert error.call_args.kwargs["alert"] is True

    mocker.stop(failing)
    run_purge()
    with sessions() as db:
        assert db.query(DataSource).count() == 0
        assert set(row_counts(db).values()) == {0}


def test_out_of_time_queues_the_next_run(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    user = UserFactory()
    source = seed_source(user, "oura")
    seeding.commit()
    detach(sessions, user.id, ProviderName.OURA)

    mocker.patch.object(purge_detached_sources_task, "_BUDGET_SECONDS", 0)
    assert purge_detached_sources_task.purge_detached_sources() == {"finished": False}
    send_task.assert_called_once_with(CeleryTask.PURGE_DETACHED_SOURCES, countdown=5)
    assert sample_count(sessions, source) == 1


@pytest.mark.parametrize("path", ["provider", "user"])
def test_enqueue_failure_leaves_the_purge_to_beat(
    sessions: Sessions, seeding: Session, http: TestClient, send_task: MagicMock, path: str
) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="oura", access_token=None)
    source = seed_source(user, "oura")
    seeding.commit()

    def broker_down(name: str, **kwargs: Any) -> None:
        if name == CeleryTask.PURGE_DETACHED_SOURCES:
            raise ConnectionError

    send_task.side_effect = broker_down
    url = f"/api/v1/users/{user.id}"
    response = http.delete(f"{url}/connections/oura/data" if path == "provider" else url)
    assert response.is_success, response.text
    assert sample_count(sessions, source) == 1

    beat = create_celery().conf.beat_schedule["purge-detached-sources"]
    assert (beat["task"], beat["schedule"]) == (CeleryTask.PURGE_DETACHED_SOURCES, 600.0)
    run_purge()
    assert sample_count(sessions, source) == 0


IDENTITY = {"device_model": "Ring", "source": "oura", "device_id": "ring-1"}


def sample(user_id: str, at: datetime, **identity: Any) -> TimeSeriesSampleCreate:
    return TimeSeriesSampleCreate(
        user_id=user_id,
        provider=ProviderName.OURA,
        series_type=SeriesType.heart_rate,
        recorded_at=at,
        value=61,
        **{**IDENTITY, **identity},
    )


def workout(user_id: str, at: datetime) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
    record = EventRecordCreate(
        id=uuid4(),
        user_id=user_id,
        provider=ProviderName.OURA,
        source_name="Ring",
        category="workout",
        type="running",
        external_id="workout-1",
        start_datetime=at,
        end_datetime=at + timedelta(hours=1),
        duration_seconds=3600,
        **IDENTITY,
    )
    return record, EventRecordDetailCreate(record_id=record.id)


def write(db: Session, user_id: str, at: datetime) -> UUID:
    """A sync's writes under the old source's identity; returns the workout's id."""
    DataPointSeriesRepository(SeriesSample).bulk_create(db, [sample(user_id, at)])
    db.commit()
    record, detail = workout(user_id, at)
    event_record_service.create(db, record)
    event_record_service.create_detail(db, detail)
    return record.id


def test_reconnect_during_the_purge(
    sessions: Sessions, seeding: Session, http: TestClient, send_task: MagicMock, mocker: MockerFixture
) -> None:
    """New data under the same device, times and ids lands in a new source, which the purge leaves alone."""
    mocker.patch.object(detached_sources, "SAMPLE_BATCH_SIZE", 10)
    user = UserFactory()
    connection = UserConnectionFactory(
        user=user, provider="oura", access_token=None, last_synced_at=datetime.now(UTC) - timedelta(hours=2)
    )
    seeding.commit()
    with sessions() as db:
        write(db, user.id, START)
        old = db.query(DataSource).one().id
        add_samples(db, old, 49)
        db.commit()

    assert http.delete(f"/api/v1/users/{user.id}/connections/oura/data").status_code == 204
    with sessions() as db:
        batch = detached_source_repository.purge_batch(db, old)
        db.commit()
        assert batch == ("series_sample", 10)

        db.query(UserConnection).filter_by(id=connection.id).update({"status": ConnectionStatus.ACTIVE})
        db.commit()
        last_synced_at = user_connection_service.stamp_last_synced_at(db, user.id, "oura")
        assert last_synced_at is None
        # The first writes of the reconnect must not turn the full window into a gap either.
        event_id = write(db, user.id, START)
        now = datetime.now(UTC)
        gap_start = user_connection_service.reconnect_gap_start(db, user.id, "oura", last_synced_at)
        send_task.reset_mock()
        send_task.return_value.id = "task-1"
        ProviderFactory().get_provider("oura").start_historical_sync(user.id, 90, since=gap_start)
        send_task.assert_called_once()
        assert send_task.call_args.args == (CeleryTask.SYNC_VENDOR_DATA,)
        start = datetime.fromisoformat(send_task.call_args.kwargs["kwargs"]["start_date"])
        assert now - timedelta(days=90) <= start <= datetime.now(UTC) - timedelta(days=90)
        new = db.query(DataSource).filter_by(user_id=user.id).one().id
        assert new != old

    run_purge()
    with sessions() as db:
        assert db.scalars(text("SELECT id FROM data_source")).all() == [new]
        assert db.query(SeriesSample.data_source_id, SeriesSample.recorded_at).all() == [(new, START)]
        assert db.query(EventRecord.id, EventRecord.data_source_id).all() == [(event_id, new)]
        assert db.query(WorkoutDetails).count() == 1
        assert db.query(DataTypeCoverage).filter_by(user_id=user.id, provider="oura").count() == 2


def test_late_writer_is_purged_and_stays_silent(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    """A sync that resolved its source before the detach writes to the detached one."""
    mocker.patch("app.services.event_record_service.svix_service.is_enabled", return_value=True)
    webhook = mocker.patch("app.services.event_record_service.on_workout_created")
    user = UserFactory()
    seeding.commit()
    with sessions() as db:
        write(db, user.id, START)
        source_id = db.query(DataSource.id).scalar()
    webhook.assert_called_once()
    webhook.reset_mock()
    late = START + timedelta(days=1)

    resolve = DataSourceRepository.batch_ensure_data_sources
    detached = False

    def detach_after_resolving(*args: Any, **kwargs: Any) -> Any:
        nonlocal detached
        resolved = resolve(*args, **kwargs)
        if not detached:
            detached = True
            assert detach(sessions, user.id, ProviderName.OURA) == 1
        return resolved

    with sessions() as db:
        mocker.patch.object(DataSourceRepository, "batch_ensure_data_sources", detach_after_resolving)
        DataPointSeriesRepository(SeriesSample).bulk_create(db, [sample(user.id, late)])
        db.commit()
        assert detached
        record = EventRecordFactory(data_source=seeding.get_one(DataSource, source_id), category="workout")
        seeding.commit()
        event_record_service.create_detail(db, EventRecordDetailCreate(record_id=record.id))
        score = HealthScoreCreate(
            id=uuid4(),
            user_id=user.id,
            provider=ProviderName.OURA,
            category=HealthScoreCategory.SLEEP,
            value=80,
            recorded_at=START,
            data_source_id=source_id,
        )
        HealthScoreRepository(HealthScore).bulk_create(db, [score])
        db.commit()

    assert sample_count(sessions, source_id) == 2
    webhook.assert_not_called()
    with sessions() as db:
        assert db.query(DataTypeCoverage).count() == 0
        assert db.query(HealthScore).count() == 0

    error = mocker.patch.object(detached_source_purge.logger, "error")
    run_purge()
    error.assert_not_called()
    with sessions() as db:
        assert db.query(DataSource).count() == 0
        assert set(row_counts(db).values()) == {0}


def test_whoop_score_after_a_detach_is_not_stored(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    """A score names its user itself, so one stored for a detached workout would show until the purge."""
    user = UserFactory()
    seeding.commit()
    raw = {
        "id": str(uuid4()),
        "user_id": 1,
        "created_at": START.isoformat(),
        "updated_at": START.isoformat(),
        "start": START.isoformat(),
        "end": (START + timedelta(hours=1)).isoformat(),
        "timezone_offset": "+00:00",
        "sport_name": "running",
        "score_state": "SCORED",
        "score": {"strain": 8.2, "average_heart_rate": 120, "max_heart_rate": 150, "kilojoule": 900.0},
    }
    workouts = ProviderFactory().get_provider("whoop").webhooks.workouts
    mocker.patch.object(workouts, "get_workout_detail_from_api", autospec=True, return_value=raw)
    warning = mocker.patch("app.services.providers.whoop.workouts.logger.warning")

    with sessions() as db:
        assert workouts.load_single_workout(db, user.id, raw["id"]) == 1
        assert db.query(HealthScore).filter_by(user_id=user.id).count() == 1  # stored while nothing is deleted
    assert detach(sessions, user.id, ProviderName.WHOOP) == 1

    create_detail = event_record_service.create_detail

    def detach_after_storing(*args: Any, **kwargs: Any) -> Any:
        stored = create_detail(*args, **kwargs)
        assert detach(sessions, user.id, ProviderName.WHOOP) == 1
        return stored

    mocker.patch.object(event_record_service, "create_detail", detach_after_storing)
    with sessions() as db:
        assert workouts.load_single_workout(db, user.id, raw["id"]) == 1
    with sessions() as db:
        assert db.query(EventRecord).count() == 2  # both detached, neither purged yet
        assert db.query(HealthScore).count() == 0
    warning.assert_not_called()  # load_single_workout logs a failure instead of raising it


def test_samples_added_between_batches_are_purged(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    source = seed_source(user := UserFactory(), "oura")
    seeding.commit()
    detach(sessions, user.id, ProviderName.OURA)
    purge_batch = detached_source_repository.purge_batch
    added = False

    def write_after_events(db: Session, source_id: UUID) -> Any:
        nonlocal added
        batch = purge_batch(db, source_id)
        if batch and batch.table == "event_record" and not added:
            added = True
            db.commit()
            with sessions() as writer:
                add_samples(writer, source_id, 5)
                writer.commit()
        return batch

    mocker.patch.object(detached_source_repository, "purge_batch", side_effect=write_after_events)
    run_purge()
    assert added
    assert sample_count(sessions, source) == 0


def test_failed_user_deletion_keeps_ownership(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture
) -> None:
    user = UserFactory()
    source = seed_source(user, "oura")
    seeding.commit()
    mocker.patch.object(user_service.crud, "delete", side_effect=RuntimeError("boom"))
    with sessions() as db, pytest.raises(RuntimeError):
        user_service.delete(db, user.id)

    assert owner_of(sessions, source) == user.id
    send_task.assert_not_called()
    with sessions() as db:
        assert db.query(User).filter_by(id=user.id).count() == 1
    run_purge()
    assert sample_count(sessions, source) == 1


@pytest.mark.parametrize("path", ["provider", "user"])
def test_lock_timeout_is_retryable(
    sessions: Sessions, seeding: Session, http: TestClient, send_task: MagicMock, mocker: MockerFixture, path: str
) -> None:
    mocker.patch.object(detached_sources, "LOCK_TIMEOUT", "100ms")
    user = UserFactory()
    synced = datetime.now(UTC)
    connection = UserConnectionFactory(user=user, provider="oura", access_token=None, last_synced_at=synced)
    source = seed_source(user, "oura")
    seeding.commit()
    url = f"/api/v1/users/{user.id}"
    url = f"{url}/connections/oura/data" if path == "provider" else url

    with sessions() as sync:
        DataSourceRepository.lock_users(sync, ProviderName.OURA, {user.id})
        response = http.delete(url)
    assert response.status_code == 503
    assert "try again" in response.json()["detail"]
    assert owner_of(sessions, source) == user.id
    with sessions() as db:
        assert db.query(HealthScore).count() == 1
        assert db.query(UserConnection.last_synced_at).filter_by(id=connection.id).scalar() == synced

    assert http.delete(url).is_success
    assert owner_of(sessions, source) is None
    run_purge()
    assert sample_count(sessions, source) == 0


def test_user_update_during_a_sync_is_retryable(
    sessions: Sessions, seeding: Session, http: TestClient, mocker: MockerFixture
) -> None:
    """The short id trigger holds the user's row from a new source until the sync commits."""
    mocker.patch.object(detached_sources, "LOCK_TIMEOUT", "100ms")
    user = UserFactory(first_name="Before")
    seeding.commit()
    url = f"/api/v1/users/{user.id}"

    def first_name() -> str | None:
        with sessions() as db:
            return db.query(User.first_name).filter_by(id=user.id).scalar()

    with sessions() as sync:
        identity = DataSourceIdentity(user.id, None, "oura", None, None)
        DataSourceRepository().batch_ensure_data_sources(sync, ProviderName.OURA, None, {identity: SourceDetails()})
        response = http.patch(url, json={"first_name": "After"})
        assert response.status_code == 503
        assert "try again" in response.json()["detail"]
        assert first_name() == "Before"
        sync.commit()

    assert http.patch(url, json={"first_name": "After"}).status_code == 200
    assert first_name() == "After"


@pytest.mark.parametrize("path", ["provider", "user"])
def test_running_sample_insert_does_not_block_the_detach(
    sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture, path: str
) -> None:
    mocker.patch.object(detached_sources, "LOCK_TIMEOUT", "100ms")
    user = UserFactory()
    source = seed_source(user, "oura")
    seeding.commit()
    with sessions() as writer:
        add_samples(writer, source, 5)
        with sessions() as db:
            if path == "provider":
                assert DataSourceRepository().delete_user_provider_data(db, user.id, ProviderName.OURA) == 1
            else:
                user_service.delete(db, user.id)
        # The purge skips the source its writer still locks instead of waiting for it.
        run_purge()
        assert owner_of(sessions, source) is None
        assert sample_count(sessions, source) == 1
        writer.commit()
    run_purge()
    assert sample_count(sessions, source) == 0


def test_two_purges_at_once(sessions: Sessions, seeding: Session, send_task: MagicMock, mocker: MockerFixture) -> None:
    mocker.patch.object(detached_sources, "SAMPLE_BATCH_SIZE", 10)
    user = UserFactory()
    sources = [seed_source(user, "oura") for _ in range(4)]
    for source in sources:
        add_samples(seeding, source, 100)
    seeding.commit()
    detach(sessions, user.id, ProviderName.OURA)
    error = mocker.patch.object(detached_source_purge.logger, "error")

    def purge(_: int) -> None:
        with sessions() as db:
            detached_source_purge.purge_detached_sources(db, budget_seconds=30)

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(purge, range(2)))
    run_purge()  # whatever both skipped because the other one held it
    error.assert_not_called()
    with sessions() as db:
        assert db.query(DataSource).count() == 0
        assert set(row_counts(db).values()) == {0}


def test_purge_leaves_owned_sources_alone(sessions: Sessions, seeding: Session) -> None:
    source = seed_source(user := UserFactory(), "oura")
    seeding.commit()
    with sessions() as db:
        assert detached_source_repository.purge_batch(db, source) is None
    run_purge()
    assert owner_of(sessions, source) == user.id
    assert sample_count(sessions, source) == 1


def test_background_jobs_skip_a_detached_source(db: Session) -> None:
    source = DataSourceFactory(user=UserFactory(), provider="oura", **IDENTITY)
    DataPointSeriesFactory(data_source=source, recorded_at=START)
    EventRecordFactory(data_source=source, category="sleep", type="sleep")
    source.user_id = None
    db.commit()
    day: date = START.date()

    rollup_queue.mark_dirty_days(db, [(source.id, day)])
    db.commit()
    archival_service._roll_up_queued_days(db, None, None, 60, False, {})
    assert not rollup_queue.has_dirty_days()
    assert db.query(SeriesAggregate).count() == 0
    assert SeriesRollupRepository().roll_up(db, source.id, {day}) == set()
    assert reclassify_naps(db, source.id, None) == []
    repo = DataSourceRepository()
    assert repo.sleep_sources(db, [ProviderName.OURA], None, 10) == []
    assert repo.get_writer_siblings(db, {source.id}) == {}
    data_type_coverage_repository.backfill_from_held_data(db, dry_run=False)
    assert db.query(DataTypeCoverage).count() == 0
