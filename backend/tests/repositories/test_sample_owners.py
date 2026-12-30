from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event
from time import monotonic, sleep
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Engine, delete, event, text
from sqlalchemy.orm import Session

from app.models import DataSource, ProviderPriority, SampleOwner, SeriesSample, User
from app.repositories import detached_sources
from app.repositories.archival_repository import DataPointSeriesArchiveRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.data_source_repository import DataSourceRepository
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.schemas.providers.throne import SessionSummary
from app.services.detached_source_purge import purge_detached_sources
from app.services.providers.coros.strategy import CorosStrategy
from app.services.providers.mcp_common import sleep as sleep_provider
from app.services.providers.throne.strategy import ThroneStrategy
from app.services.user_service import user_service
from scripts.data_migrations.merge_duplicate_data_sources import merge_duplicate_data_sources
from tests.factories import DataSourceFactory, UserFactory
from tests.providers.throne.conftest import session_json

START = datetime(2026, 2, 1, tzinfo=UTC)


@pytest.mark.parametrize("value", [60, 61])
@pytest.mark.parametrize("provider", ["sleep", "throne"])
@pytest.mark.parametrize("timing", ["committed", "waiting", "before_link"])
def test_reassignment_during_cleanup(engine: Engine, provider: str, timing: str, value: int) -> None:
    # The db fixture wraps commits in savepoints. Use independent real transactions here.
    user_id = f"race-{uuid4()}"
    new_owner = str(uuid4())
    updated = Event()
    worker: Future[None] | None = None

    def reassign(cleanup_pid: int) -> None:
        with Session(engine) as writer, writer.begin():

            def wait_for_cleanup() -> None:
                updated.set()
                # Proceed only when PostgreSQL confirms cleanup is waiting on this worker.
                blocked = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))")
                deadline = monotonic() + 4
                while not writer.scalar(blocked, {"pid": cleanup_pid}):
                    assert monotonic() < deadline, "cleanup never waited on the reassigned sample"
                    sleep(0.01)

            if timing == "before_link":
                # If cleanup locks the link first, resuming the writer here would deadlock.
                @event.listens_for(writer.connection(), "before_cursor_execute")
                def pause_before_link(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
                    if "INSERT INTO sample_owner" in statement:
                        wait_for_cleanup()

            DataPointSeriesRepository(SeriesSample).bulk_create(writer, [replacement])
            if timing == "waiting":
                wait_for_cleanup()

    def start_writer() -> None:
        nonlocal worker
        assert db.scalar(text("SHOW transaction_isolation")) == "read committed"
        worker = pool.submit(reassign, db.scalar(text("SELECT pg_backend_pid()")))
        if timing == "committed":
            worker.result(timeout=5)
        else:
            assert updated.wait(timeout=5)

    end = START + timedelta(hours=4)
    # Cleanup commits midway. Pin its connection, or the pool can hand it another one and cleanup_pid goes stale.
    with engine.connect() as connection, Session(connection) as db, ThreadPoolExecutor(max_workers=1) as pool:
        # Source creation also commits a global priority outside the user cascade.
        slug = ProviderName.COROS if provider == "sleep" else ProviderName.THRONE
        had_priority = db.query(ProviderPriority).filter_by(provider=slug).first() is not None
        try:
            db.add(User(id=user_id))
            db.commit()
            if provider == "sleep":
                data = CorosStrategy().data_247
                night = sleep_provider.Night(START.date(), None, [sleep_provider.Session("old", START, end)])
                session = night.sessions[0]
                session.samples = [(START + timedelta(hours=3), SeriesType.heart_rate, 60)]
                data._save(db, user_id, [night])
                db.commit()
                replacement = sample(user_id).model_copy(
                    update={
                        "zone_offset": "+00:00",
                        "owner_id": new_owner,
                        "recorded_at": START + timedelta(hours=3),
                        "value": value,
                    }
                )
                start_writer()
                session.end = START + timedelta(hours=2)
                session.samples = []
                data._save(db, user_id, [night])
            else:
                current = SessionSummary.model_validate(session_json(new_owner, start="2026-02-01T01:00:00"))
                reading = TimeSeriesSampleCreate(
                    user_id=user_id,
                    source="throne",
                    series_type=SeriesType.throne_gut_health_score,
                    recorded_at=current.start_time,
                    value=60,
                    owner_id="old",
                )
                DataPointSeriesRepository(SeriesSample).bulk_create(db, [reading])
                db.commit()
                replacement = reading.model_copy(update={"owner_id": new_owner, "value": value})
                start_writer()
                ThroneStrategy().data_247._delete_stale(db, user_id, [current], START, end)
            assert worker is not None
            worker.result(timeout=5)
            db.commit()
            assert db.execute(
                text("""
                SELECT owner_id, value FROM series_sample
                JOIN sample_owner USING (data_source_id, series_type_definition_id, recorded_at)
                JOIN data_source ON data_source.id = data_source_id
                WHERE user_id = :user
            """),
                {"user": user_id},
            ).all() == [(new_owner, value)]
        finally:
            db.rollback()
            db.execute(delete(User).where(User.id == user_id))
            if not had_priority:
                db.execute(delete(ProviderPriority).where(ProviderPriority.provider == slug))
            db.commit()


def sample(user_id: str) -> TimeSeriesSampleCreate:
    return TimeSeriesSampleCreate(
        user_id=user_id, source="coros", series_type=SeriesType.heart_rate, recorded_at=START, value=50, owner_id="a"
    )


@pytest.mark.parametrize("provider", ["coros", "eight_sleep", "orion_sleep", "throne"])
def test_bulk_write_stores_the_owner_link_and_the_short_ids(db: Session, provider: str) -> None:
    UserFactory()  # so the user's number differs from the source's
    user = UserFactory()
    creator = sample(user.id).model_copy(update={"source": provider, "owner_id": "session-1"})

    DataPointSeriesRepository(SeriesSample).bulk_create(db, [creator])

    source = db.query(DataSource).filter_by(user_id=user.id, provider=provider).one()
    stored = db.query(SeriesSample).filter_by(data_source_id=source.id).one()
    assert db.query(SampleOwner.owner_id).filter_by(data_source_id=source.id).all() == [("session-1",)]
    assert (stored.user_short_id, stored.source_short_id, stored.type_short_id) == (
        user.short_id,
        source.short_id,
        get_series_type_id(SeriesType.heart_rate),
    )


def test_owner_only_conflicts_and_rollback(db: Session) -> None:
    repo = DataPointSeriesRepository(SeriesSample)
    creator = sample(UserFactory().id).model_copy(update={"count": 3})
    repo.create(db, creator)
    assert db.query(SampleOwner.owner_id).scalar() == "a"
    assert repo.create(db, creator).value == 50
    changed = creator.model_copy(update={"owner_id": "b"})
    repo.bulk_create(db, [creator, changed])
    assert db.query(SampleOwner.owner_id).scalar() == "b"
    db.commit()
    repo.bulk_create(db, [creator.model_copy(update={"owner_id": None, "value": 60})])
    assert db.query(SampleOwner).count() == 0
    assert db.query(SeriesSample.value).scalar() == 60
    db.rollback()
    assert db.query(SeriesSample.value).scalar() == 50
    assert db.query(SampleOwner.owner_id).scalar() == "b"
    other = creator.model_copy(update={"source": "oura", "owner_id": None})
    repo.bulk_create(db, [changed, creator.model_copy(update={"owner_id": None}), other])
    assert db.query(SampleOwner).count() == 0


@pytest.mark.parametrize("path", ["range", "retention", "source"])
def test_sample_deletes_cascade(db: Session, path: str) -> None:
    repo = DataPointSeriesRepository(SeriesSample)
    user_id = UserFactory().id
    repo.bulk_create(db, [sample(user_id)])
    link = db.query(SampleOwner).one()
    if path == "range":
        repo.delete_range(
            db, user_id, ProviderName.COROS, link.series_type_definition_id, START, START + timedelta(days=1)
        )
    elif path == "retention":
        DataPointSeriesArchiveRepository().delete_days(db, link.data_source_id, [START.date()])
    else:
        db.query(DataSource).filter_by(id=link.data_source_id).delete()
    assert db.query(SeriesSample).count() == db.query(SampleOwner).count() == 0


def test_link_follows_merged_source(db: Session) -> None:
    user = UserFactory()
    creator = sample(user.id)
    creator.device_model = "unknown"
    DataPointSeriesRepository(SeriesSample).bulk_create(db, [creator])
    target = DataSourceFactory(user=user, provider=ProviderName.COROS, device_model=None, source="coros")
    assert db.query(SampleOwner.data_source_id).scalar() != target.id
    assert merge_duplicate_data_sources(db, dry_run=False)["merged_sources"] == 1
    assert db.query(SampleOwner.data_source_id).scalar() == target.id
    assert db.query(SampleOwner.owner_id).scalar() == "a"


@pytest.mark.parametrize("path", ["account", "provider"])
def test_deletion_leaves_samples_to_purge_batches(db: Session, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    monkeypatch.setattr(detached_sources, "SAMPLE_BATCH_SIZE", 2)
    user_id = UserFactory().id
    other_id = UserFactory().id
    rows = [
        sample(user_id).model_copy(update={"recorded_at": START + timedelta(seconds=i), "owner_id": None})
        for i in range(1, 5)
    ]
    rows.extend([sample(user_id), sample(other_id), sample(user_id).model_copy(update={"source": "throne"})])
    DataPointSeriesRepository(SeriesSample).bulk_create(db, rows)
    db.commit()
    batches: list[int] = []

    @event.listens_for(db.connection(), "after_cursor_execute")
    def record_batch(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if statement.strip().startswith("DELETE FROM series_sample "):
            batches.append(cursor.rowcount)

    if path == "account":
        user_service.delete(db, user_id)
    else:
        assert DataSourceRepository().delete_user_provider_data(db, user_id, ProviderName.COROS) == 1
    assert batches == []
    assert db.query(SeriesSample).count() == len(rows)
    assert purge_detached_sources(db, budget_seconds=60)
    # Each source ends with an empty batch: 5 COROS samples, and 1 Throne sample when the whole account goes.
    assert sorted(batches) == ([0, 0, 1, 1, 2, 2] if path == "account" else [0, 1, 2, 2])
    expected = {(other_id, ProviderName.COROS)}
    if path == "provider":
        expected.add((user_id, ProviderName.THRONE))
    for model in (SeriesSample, SampleOwner):
        assert (
            set(db.query(DataSource.user_id, DataSource.provider).join(model, model.data_source_id == DataSource.id))
            == expected
        )
