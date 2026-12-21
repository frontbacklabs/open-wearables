from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.orm import Session

from app.models import DataSource, SampleOwner, SeriesSample
from app.repositories import sample_owners
from app.repositories.archival_repository import DataPointSeriesArchiveRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.sample_owners import HAS_LEGACY_ID
from app.schemas.enums import ProviderName, SeriesType
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.services.user_service import user_service
from scripts.data_migrations.merge_duplicate_data_sources import merge_duplicate_data_sources
from tests.factories import DataSourceFactory, UserFactory

START = datetime(2026, 2, 1, tzinfo=UTC)


def sample(user_id: str) -> TimeSeriesSampleCreate:
    return TimeSeriesSampleCreate(
        user_id=user_id, source="coros", series_type=SeriesType.heart_rate, recorded_at=START, value=50, owner_id="a"
    )


def test_owner_only_conflicts_and_rollback(db: Session) -> None:
    repo = DataPointSeriesRepository(SeriesSample)
    creator = sample(UserFactory().id)
    repo.create(db, creator)
    assert db.query(SampleOwner.owner_id).scalar() == "a"
    changed = creator.model_copy(update={"owner_id": "b"})
    repo.bulk_create(db, [creator, changed])
    assert db.query(SampleOwner.owner_id).scalar() == "b"
    if HAS_LEGACY_ID:
        assert db.scalar(text("SELECT external_id FROM series_sample")) == "b"
    db.commit()
    repo.bulk_create(db, [creator.model_copy(update={"owner_id": None, "value": 60})])
    assert db.query(SampleOwner).count() == 0
    assert db.query(SeriesSample.value).scalar() == 60
    db.rollback()
    assert db.query(SeriesSample.value).scalar() == 50
    assert db.query(SampleOwner.owner_id).scalar() == "b"
    repo.bulk_create(db, [changed, creator.model_copy(update={"owner_id": None})])
    assert db.query(SampleOwner).count() == 0
    if HAS_LEGACY_ID:
        assert db.scalar(text("SELECT external_id FROM series_sample")) is None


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
def test_purge_batches_before_parent_cascade(db: Session, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    monkeypatch.setattr(sample_owners, "_DELETE_BATCH_SIZE", 2)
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
        assert sorted(batches) == [1, 1, 2, 2]
    else:
        assert DataSourceRepository().delete_user_provider_data(db, user_id, ProviderName.COROS) == 1
        assert batches == [2, 2, 1]
    expected = {(other_id, ProviderName.COROS)}
    if path == "provider":
        expected.add((user_id, ProviderName.THRONE))
    for model in (SeriesSample, SampleOwner):
        assert (
            set(db.query(DataSource.user_id, DataSource.provider).join(model, model.data_source_id == DataSource.id))
            == expected
        )
