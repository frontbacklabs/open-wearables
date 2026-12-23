"""Synthetic device responses inferred from the guide, exercised against PostgreSQL."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, call
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, EventRecordAggregate, SeriesAggregate, SeriesSample
from app.repositories.coros_sources import reconcile_samples
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.schemas.enums import ComputedBy, ProviderName
from app.services.archival_service import ArchivalService
from app.services.providers.coros import mapping
from app.services.providers.coros.client import CorosClient
from app.services.providers.coros.strategy import CorosStrategy
from app.services.timeseries_service import timeseries_service
from app.utils.exceptions import ProviderAuthRejectedError, ProviderError, ProviderRateLimitError
from tests.factories import ApiKeyFactory, DataPointSeriesFactory, DataSourceFactory, EventRecordFactory, UserFactory
from tests.utils import api_key_headers

DAY = datetime(2026, 10, 15, tzinfo=UTC)
WATCH = "COROS PACE 3"
ONE = {"devices": [{"deviceName": f" {WATCH} "}]}
TWO = {"devices": [WATCH, "VERTIX 2"]}
NONE = {"devices": []}


def sync(
    db: Session,
    mocker: MockerFixture,
    user_id: str,
    inventory: object,
    extra: bool = False,
    day: datetime = DAY,
    timezone: str = "UTC",
    overnight: bool = False,
) -> None:
    date = day.date().isoformat()
    readings = [{"timestamp": f"{date}T10:30:00Z", "heartRate": 123}]
    if extra:
        readings.append({"timestamp": f"{date}T10:30:30Z", "heartRate": 144})
        readings.append({"timestamp": f"{date}T10:31:00Z", "heartRate": 144})
    if overnight:
        readings.append({"timestamp": f"{date}T05:00:00Z", "heartRate": 60})
    naps = [{"start": f"{date}T13:00", "end": f"{date}T13:30"}] if extra else []
    pages = {
        "queryDevices": inventory,
        "querySleepOverview": {"date": date, "start": f"{date}T01:00", "end": f"{date}T09:00", "naps": naps},
        "querySleepStages": {"stages": []},
        "queryDailyHealthData": {"date": date, "steps": 321, "timezone": timezone},
        "querySleepHrv": {"date": date, "averageHrv": 41},
        "queryHeartRateTimeSeries": {"samples": readings},
    }

    def respond(name: str, **kwargs: object) -> object:
        page = pages[name]
        if isinstance(page, Exception):
            raise page
        return page

    calls = mocker.patch.object(CorosClient, "call", side_effect=respond)
    data = CorosStrategy().data_247
    assert data
    result = data.load_and_save_all(db, user_id, day, day)
    assert not result.failures
    assert calls.call_args_list.count(call("queryDevices")) == 1
    mocker.stop(calls)


@pytest.mark.parametrize(
    ("page", "model"),
    [
        (ONE, WATCH),
        ({"total": 1, "data": ONE}, WATCH),
        ({"total": 2, "data": ONE}, None),
        ({"totalCount": 2, "data": {"total": 1, **ONE}}, None),
        ({"text": "Bound Devices:\n1. Device Name: APEX 2 Pro\n2. POD 2\n3. COROS Heart Rate Monitor"}, "APEX 2 Pro"),
        ({"data": [{"device_model": "NOMAD"}, {"name": "POD"}]}, "NOMAD"),
        ({"devices": ["APEX 2 Pro 46mm"]}, "APEX 2 Pro 46mm"),
        ({"devices": ["DURA"]}, None),
        ({"devices": [WATCH, "COROS DURA"]}, None),
        ({"devices": [WATCH, "Ryan's PACE 3"]}, None),
        ({"devices": ["PACE 3 (Ryan)"]}, None),
        ({"devices": ["PACE 3 SN12345678"]}, None),
        ({"devices": ["PACE 12345678"]}, None),
        (TWO, None),
        ({"devices": [WATCH, WATCH]}, None),
        (NONE, None),
        ({"devices": ["POD", "Heart Rate Monitor"]}, None),
        ({"devices": [WATCH, "Mystery"]}, None),
        ({"devices": [WATCH, {}]}, None),
        ({"devices": [WATCH], "nextCursor": "more"}, None),
        (ProviderError("coros"), None),
        (TimeoutError(), None),
    ],
)
def test_watch_selection(db: Session, mocker: MockerFixture, page: object, model: str | None) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, page)
    assert db.query(DataSource).one().device_model == model
    assert db.query(EventRecord).count() == 1
    assert db.query(SeriesSample).count() == 1
    assert db.query(SeriesAggregate).count() == 2


@pytest.mark.parametrize(("first", "second"), [(NONE, ONE), (ONE, NONE), (ONE, TWO)])
def test_replay(db: Session, client: TestClient, mocker: MockerFixture, first: dict, second: dict) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, first)
    sync(db, mocker, user.id, second)
    assert db.query(EventRecord).count() == 1
    assert db.query(SeriesSample).count() == 1
    assert db.query(SeriesAggregate).count() == 2
    source = db.query(DataSource).filter_by(device_model=WATCH).one()
    assert db.query(SeriesAggregate).filter_by(data_source_id=source.id).count() == 2
    headers = api_key_headers(ApiKeyFactory().plain_key)
    start, end = "2026-10-15T00:00:00Z", "2026-10-16T00:00:00Z"
    for path in ("summaries/activity", "summaries/sleep", "timeseries"):
        params = {"start_date": start, "end_date": end}
        if path == "timeseries":
            params = {"start_time": start, "end_time": end, "types": "heart_rate"}
        response = client.get(f"/api/v1/users/{user.id}/{path}", headers=headers, params=params)
        assert response.status_code == 200
        (item,) = response.json()["data"]
        assert item["source"]["device"] == WATCH
        if path == "summaries/activity":
            assert item["steps"] == 321


def test_new_reading_does_not_inherit_previous_watch(db: Session, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE)
    sync(db, mocker, user.id, TWO, extra=True)
    readings = db.query(DataSource.device_model).join(SeriesSample).order_by(SeriesSample.recorded_at)
    assert readings.all() == [(WATCH,), (None,), (None,)]


@pytest.mark.parametrize("tool", ["queryDevices", "queryActivityDetail"])
@pytest.mark.parametrize("error", [ProviderAuthRejectedError, ProviderRateLimitError])
def test_required_errors_propagate(mocker: MockerFixture, tool: str, error: type[ProviderError]) -> None:
    client = CorosClient(MagicMock(), "fixture", MagicMock(provider_name="coros"))
    mocker.patch.object(client, "call", side_effect=error("coros"))
    with pytest.raises(error):
        client.device_model(tool)


def test_garmin_still_distinguishes_unknown_model(db: Session) -> None:
    user = UserFactory()
    repo = DataSourceRepository()
    unknown = repo.ensure_data_source(db, user.id, ProviderName.GARMIN, source="garmin")
    known = repo.ensure_data_source(db, user.id, ProviderName.GARMIN, source="garmin", device_model="Forerunner")
    assert unknown.id != known.id
    assert unknown.device_model is None


@pytest.mark.parametrize("tool", ["queryDevices", "queryActivityDetail"])
def test_malformed_page_warns_without_payload(mocker: MockerFixture, tool: str) -> None:
    client = CorosClient(MagicMock(), "fixture", MagicMock(provider_name="coros"))
    client.request_id = 1
    mocker.patch.object(client, "_post", return_value={"structuredContent": {"unexpected": WATCH}})
    warning = mocker.patch("app.services.providers.coros.client.logger.warning")
    assert client.device_model(tool) is None
    warning.assert_called_once_with("Optional device lookup failed", provider="coros", tool=tool)


@pytest.mark.parametrize("tool", ["queryDevices", "querySleepOverview"])
def test_auth_rejection_reaches_sync_step(db: Session, mocker: MockerFixture, tool: str) -> None:
    def respond(name: str, **kwargs: object) -> dict:
        if name == tool:
            raise ProviderAuthRejectedError("coros")
        return {"devices": [], "days": []}

    mocker.patch.object(CorosClient, "call", side_effect=respond)
    data = CorosStrategy().data_247
    assert data
    result = data.load_and_save_all(db, UserFactory().id, DAY, DAY)
    assert result.outcomes["sleep"].error_code == "http_401"


def test_replacement_keeps_history(db: Session, client: TestClient, mocker: MockerFixture) -> None:
    user = UserFactory()
    replacement = {"devices": ["COROS PACE 4"]}
    sync(db, mocker, user.id, ONE)
    sync(db, mocker, user.id, replacement)
    sync(db, mocker, user.id, replacement, day=DAY.replace(day=16))
    assert db.query(SeriesAggregate).count() == 4
    assert db.query(SeriesSample).count() == 2
    assert db.query(EventRecord).count() == 2
    for model in (WATCH, "COROS PACE 4"):
        source = db.query(DataSource).filter_by(device_model=model).one()
        assert db.query(SeriesAggregate).filter_by(data_source_id=source.id).count() == 2
        assert db.query(SeriesSample).filter_by(data_source_id=source.id).count() == 1
        assert db.query(EventRecord).filter_by(data_source_id=source.id).count() == 1
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/activity",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-17T00:00:00Z"},
    )
    assert response.status_code == 200
    assert sorted((row["date"], row["steps"], row["source"]["device"]) for row in response.json()["data"]) == [
        ("2026-10-15", 321, WATCH),
        ("2026-10-16", 321, "COROS PACE 4"),
    ]


def test_replacement_nap_stays_in_sleep_summary(db: Session, client: TestClient, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE)
    sync(db, mocker, user.id, {"devices": ["PACE 4"]}, extra=True)
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/sleep",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-16T00:00:00Z"},
    )
    assert response.status_code == 200
    (summary,) = response.json()["data"]
    assert summary["total_duration_minutes"] == 510
    assert summary["nap_count"] == 1
    assert len(summary["sessions"]) == 2
    assert summary["source"]["device"] is None


def test_mixed_watch_intensity_minutes(db: Session, client: TestClient, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE)
    sync(db, mocker, user.id, TWO, extra=True)
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/activity",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-16T00:00:00Z"},
    )
    assert response.status_code == 200
    (summary,) = response.json()["data"]
    assert summary["heart_rate"] == {"min_bpm": 123, "max_bpm": 144, "avg_bpm": 137}
    minutes = summary["intensity_minutes"]
    assert minutes["light"] + minutes["moderate"] + minutes["vigorous"] == 2
    assert summary["steps"] == 321
    assert summary["source"]["device"] is None


@pytest.mark.parametrize("boundary", ["global", "source"])
def test_archived_rollup_survives_partial_replay(db: Session, mocker: MockerFixture, boundary: str) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE, extra=True)
    source = db.query(DataSource).one()
    SeriesRollupRepository().roll_up(db, source.id, [DAY.date()])
    db.query(SeriesSample).delete()
    db.commit()
    # A late partial upload arrives before the model becomes known.
    DataPointSeriesFactory(data_source=source, recorded_at=DAY.replace(hour=10, minute=30), value=123)
    db.commit()
    cutoff = DAY.replace(day=16).date()
    mocker.patch(
        "app.repositories.archival_repository.ArchivalSettingRepository.deleted_before",
        return_value=cutoff if boundary == "global" else None,
    )
    mocker.patch(
        "app.integrations.rollup_queue.source_deleted_before", return_value=cutoff if boundary == "source" else None
    )
    sync(db, mocker, user.id, ONE)
    aggregate = db.query(SeriesAggregate).filter_by(computed_by=ComputedBy.OPEN_WEARABLES).one()
    assert aggregate.count == 3
    assert db.query(SeriesSample).one().data_source_id == aggregate.data_source_id


def test_rollup_takes_replay_lock(db: Session, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE)
    source = db.query(DataSource).one()
    lock = mocker.spy(DataSourceRepository, "lock_users")
    SeriesRollupRepository().roll_up(db, source.id, [DAY.date()])
    lock.assert_called_once_with(db, ProviderName.COROS, {user.id})
    db.commit()
    sync(db, mocker, user.id, ONE)
    assert db.query(SeriesAggregate).filter_by(data_source_id=source.id).count() == 0


@pytest.mark.parametrize(("first", "second"), [(NONE, ONE), (ONE, TWO), (ONE, ONE), (ONE, {"devices": ["PACE 4"]})])
def test_replay_after_zone_change(
    db: Session, client: TestClient, mocker: MockerFixture, first: dict, second: dict
) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, first)
    sync(db, mocker, user.id, second, timezone="America/New_York")
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/activity",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-16T00:00:00Z"},
    )
    assert response.status_code == 200
    (summary,) = response.json()["data"]
    assert summary["steps"] == 321
    assert summary["source"]["device"] == WATCH
    assert db.query(SeriesAggregate).count() == 2


def test_replay_corrects_legacy_duplicate_day(db: Session, client: TestClient, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE)
    # Legacy imports keyed by UTC midnight could store the same local date twice.
    original = db.query(SeriesAggregate).filter_by(sum=321).one()
    metric = original.series_type_definition_id
    db.add(
        SeriesAggregate(
            id=uuid4(),
            data_source_id=original.data_source_id,
            series_type_definition_id=original.series_type_definition_id,
            period_kind=original.period_kind,
            period_start=original.period_start + timedelta(hours=2),
            period_end=original.period_end + timedelta(hours=2),
            zone_offset="-02:00",
            computed_by=ComputedBy.PROVIDER,
            sum=100,
            count=1,
        )
    )
    original.sum = 200
    db.commit()
    sync(db, mocker, user.id, ONE)
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/activity",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-16T00:00:00Z"},
    )
    assert response.status_code == 200
    (summary,) = response.json()["data"]
    assert summary["steps"] == 321
    assert summary["source"]["device"] == WATCH
    assert db.query(SeriesAggregate).filter_by(series_type_definition_id=metric).count() == 1


@pytest.mark.parametrize(
    "rollup", ["raw", "duplicate", "archived", "late", "shortened", "missing_marker", "first_rollup", "fall_back"]
)
def test_partial_sleep_replay_keeps_all_readings(
    db: Session, client: TestClient, mocker: MockerFixture, rollup: str
) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE, overnight=True)
    original = db.query(DataSource).one()
    sample = db.query(SeriesSample).filter_by(recorded_at=DAY.replace(hour=5)).one()
    db.add(
        SeriesSample(
            data_source_id=original.id,
            recorded_at=DAY.replace(hour=4),
            series_type_definition_id=sample.series_type_definition_id,
            value=80,
        )
    )
    db.commit()
    sync(db, mocker, user.id, ONE, overnight=True)
    if rollup in {"raw", "duplicate"}:
        DataPointSeriesFactory(data_source=original, recorded_at=DAY.replace(hour=5), value=60)
        db.commit()
    if rollup != "raw":
        watch = db.query(DataSource).filter_by(device_model=WATCH).one()
        if rollup == "fall_back":
            # Local 23:30 falls past the day boundary computed with the earlier offset.
            db.query(SeriesSample).filter_by(data_source_id=original.id).update({"zone_offset": "-04:30"})
            db.add(
                SeriesSample(
                    data_source_id=original.id,
                    recorded_at=DAY - timedelta(hours=10),
                    zone_offset="-03:30",
                    series_type_definition_id=1,
                    value=90,
                )
            )
            db.query(EventRecord).one().start_datetime = DAY.replace(hour=3, minute=45)
            db.query(EventRecord).one().zone_offset = "-04:30"
            db.commit()
        SeriesRollupRepository().roll_up(db, original.id, [DAY.date() - timedelta(days=1), DAY.date()])
        if rollup == "shortened":
            db.query(EventRecord).one().start_datetime = DAY.replace(hour=4, minute=30)
            db.commit()
        else:
            db.query(SeriesSample).filter_by(data_source_id=original.id).delete()
            if rollup == "first_rollup":
                db.query(EventRecordAggregate).delete()
            if rollup == "late":
                db.add(
                    SeriesSample(
                        data_source_id=watch.id, recorded_at=DAY.replace(hour=6), series_type_definition_id=1, value=100
                    )
                )
            db.commit()
            mocker.patch(
                "app.integrations.rollup_queue.source_deleted_before",
                side_effect=lambda source: (
                    DAY.date() + timedelta(days=1) if source == original.id and rollup != "missing_marker" else None
                ),
            )
        SeriesRollupRepository().roll_up(db, watch.id, [DAY.date()])
        db.commit()
        assert db.query(EventRecordAggregate).one().count == (1 if rollup in {"shortened", "first_rollup"} else 2)
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/sleep",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-15T00:00:00Z", "end_date": "2026-10-16T00:00:00Z"},
    )
    assert response.status_code == 200
    (summary,) = response.json()["data"]
    assert summary["avg_heart_rate_bpm"] == (60 if rollup in {"shortened", "first_rollup"} else 70)


@pytest.mark.parametrize("unavailable", [False, True])
def test_complete_sleep_correction_survives_unrelated_retention(
    db: Session, mocker: MockerFixture, unavailable: bool
) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE, overnight=True)
    sync(db, mocker, user.id, NONE, day=DAY + timedelta(days=5))
    watch = db.query(DataSource).filter_by(device_model=WATCH).one()
    repo = SeriesRollupRepository()
    repo.roll_up(db, watch.id, [DAY.date()])
    db.commit()
    db.query(SeriesSample).filter_by(recorded_at=DAY.replace(hour=5)).update({"value": 76})
    db.commit()
    watermark = mocker.patch("app.integrations.rollup_queue.source_deleted_before")
    if unavailable:
        watermark.side_effect = ConnectionError
        with pytest.raises(ConnectionError):
            repo.roll_up(db, watch.id, [DAY.date()])
        db.rollback()
    watermark.side_effect = lambda source: None if source == watch.id else DAY.date() + timedelta(days=6)
    repo.roll_up(db, watch.id, [DAY.date()])
    db.commit()
    assert db.query(EventRecordAggregate).one().avg == 76


@pytest.mark.parametrize("travel", [False, True])
def test_current_night_correction_after_midnight(db: Session, mocker: MockerFixture, travel: bool) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE, overnight=True)
    sync(db, mocker, user.id, NONE, day=DAY + timedelta(days=4))
    watch = db.query(DataSource).filter_by(device_model=WATCH).one()
    other = db.query(DataSource).filter_by(device_model=None).one()
    repo = SeriesRollupRepository()
    day = DAY if travel else DAY - timedelta(days=1)
    db.add(
        SeriesSample(
            data_source_id=other.id,
            recorded_at=day.replace(hour=12),
            series_type_definition_id=1,
            value=92,
            zone_offset="+00:00",
        )
    )
    if travel:
        db.add(
            SeriesSample(
                data_source_id=other.id,
                recorded_at=day + timedelta(hours=28),
                series_type_definition_id=1,
                value=84,
                zone_offset="-06:00",
            )
        )
    db.commit()
    repo.roll_up(db, other.id, [day.date()])
    if not travel:
        db.query(SeriesSample).filter_by(data_source_id=other.id).delete()
        mocker.patch(
            "app.integrations.rollup_queue.source_deleted_before",
            side_effect=lambda source: DAY.date() if source == other.id else None,
        )
    db.query(SeriesSample).filter_by(recorded_at=DAY.replace(hour=5)).update({"value": 76})
    db.commit()
    repo.roll_up(db, watch.id, [DAY.date()])
    db.commit()
    assert db.query(EventRecordAggregate).one().avg == 76


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("boundary", ["global", "source", "missing_marker"])
def test_expired_day_replay_does_not_rebuild_heart_rate(
    db: Session, mocker: MockerFixture, full: bool, boundary: str
) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE, extra=True)
    original = db.query(DataSource).one()
    cutoff = DAY.date() + timedelta(days=1)
    retention = ArchivalService()
    mocker.patch.object(retention, "_mark_source_deleted_before")
    assert sum(retention._delete_source_before(db, original.id, cutoff, True, None)) == 3
    frozen = db.query(SeriesAggregate).filter_by(computed_by=ComputedBy.OPEN_WEARABLES)
    saved = frozen.one()
    identity = (saved.id, saved.data_source_id, saved.avg, saved.count)
    assert saved.count == 3
    assert db.query(SeriesSample).count() == 0
    # Simulate importing the step metric for this date for the first time on replay.
    db.query(SeriesAggregate).filter_by(sum=321).delete()
    db.commit()
    global_cutoff = cutoff if boundary == "global" else None
    mocker.patch(
        "app.repositories.archival_repository.ArchivalSettingRepository.deleted_before", return_value=global_cutoff
    )
    mocker.patch(
        "app.integrations.rollup_queue.source_deleted_before",
        side_effect=lambda source: cutoff if boundary == "source" and source == original.id else None,
    )
    sync(db, mocker, user.id, ONE, extra=full)
    assert db.query(SeriesSample).count() == 0
    for source in db.query(DataSource).all():
        list(retention._delete_source_before(db, source.id, cutoff, True, global_cutoff))
    assert sum(row.count for row in frozen) == 3
    row = frozen.one()
    assert (row.id, row.data_source_id, row.avg, row.count) == identity
    assert original.device_model is None
    sync(db, mocker, user.id, ONE, day=DAY + timedelta(days=1))
    watch = db.query(DataSource).filter_by(device_model=WATCH).one()
    assert db.query(SeriesSample).one().data_source_id == watch.id
    assert db.query(SeriesAggregate).filter_by(sum=321, data_source_id=watch.id).count() == 2


def test_missing_retention_status_keeps_live_samples(db: Session, mocker: MockerFixture) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE)
    source = db.query(DataSource).one()
    SeriesRollupRepository().roll_up(db, source.id, [DAY.date()])
    db.commit()
    mocker.patch("app.integrations.rollup_queue.source_deleted_before", side_effect=ConnectionError)
    sync(db, mocker, user.id, ONE, extra=True)
    assert db.query(SeriesSample).count() == 3
    assert db.query(SeriesSample).filter_by(data_source_id=source.id).count() == 1


@pytest.mark.parametrize("mode", ["raw", "rolled", "retained", "provider"])
def test_split_workout_heart_rate(db: Session, client: TestClient, mocker: MockerFixture, mode: str) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, NONE, extra=True)
    original = db.query(DataSource).one()
    sync(db, mocker, user.id, ONE)
    watch = db.query(DataSource).filter_by(device_model=WATCH).one()
    workout = EventRecordFactory(data_source=watch, start_datetime=DAY.replace(hour=10))
    # A duplicate instant, another user's watch, another provider and an out-of-window point.
    DataPointSeriesFactory(data_source=original, recorded_at=DAY.replace(hour=10, minute=30), value=123)
    for source in (
        DataSourceFactory(user=user, provider="oura"),
        DataSourceFactory(user=UserFactory(), provider="coros"),
    ):
        DataPointSeriesFactory(data_source=source, recorded_at=DAY.replace(hour=10, minute=40), value=190)
    DataPointSeriesFactory(data_source=watch, recorded_at=DAY.replace(hour=12), value=190)
    if mode == "provider":
        db.add(
            EventRecordAggregate(
                id=uuid4(),
                record_id=workout.id,
                series_type_definition_id=1,
                computed_by=ComputedBy.PROVIDER,
                avg=115,
                count=1,
            )
        )
    db.commit()
    repo = SeriesRollupRepository()
    if mode != "raw":
        repo.roll_up(db, watch.id, [DAY.date()])
        db.commit()
    if mode == "retained":
        retention = ArchivalService()
        mocker.patch.object(retention, "_mark_source_deleted_before")
        cutoff = DAY.date() + timedelta(days=1)
        list(retention._delete_source_before(db, original.id, cutoff, True, None))
        mocker.patch(
            "app.integrations.rollup_queue.source_deleted_before",
            side_effect=lambda source: cutoff if source == original.id else None,
        )
        sync(db, mocker, user.id, ONE)
        repo.roll_up(db, watch.id, [DAY.date()])
        db.commit()
    if mode in {"rolled", "retained"}:
        stats = db.query(EventRecordAggregate).filter_by(record_id=workout.id).one()
        assert stats.count == 3
        assert (stats.min, stats.avg, stats.max) == (123, 137, 144)
    response = client.get(
        f"/api/v1/users/{user.id}/events/workouts",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": DAY.isoformat(), "end_date": (DAY + timedelta(days=1)).isoformat()},
    )
    assert response.status_code == 200
    (item,) = response.json()["data"]
    assert item["avg_heart_rate_bpm"] == (115 if mode == "provider" else 137)


@pytest.mark.parametrize("extra", [False, True])
def test_offset_correction_keeps_old_day_live(db: Session, mocker: MockerFixture, extra: bool) -> None:
    user = UserFactory()
    sync(db, mocker, user.id, ONE, extra=extra)
    source = db.query(DataSource).one()
    repo = SeriesRollupRepository()
    repo.roll_up(db, source.id, [DAY.date()])
    db.commit()

    def save(timestamp: str) -> None:
        point = mapping.heart_rate({"timestamp": timestamp, "heartRate": 123}, user.id, WATCH)
        assert point
        samples = [point]
        reconcile_samples(db, user.id, samples)
        if samples:
            timeseries_service.bulk_create_samples(db, samples)
        db.commit()

    # 10:30 UTC now belongs to the following local day.
    save("2026-10-16T00:30:00+14:00")
    save("2026-10-15T11:00:00Z")
    assert db.query(SeriesSample).filter_by(recorded_at=DAY.replace(hour=11)).count() == 1
    repo.roll_up(db, source.id, [DAY.date(), DAY.date() + timedelta(days=1)])
    rows = db.query(SeriesAggregate).filter_by(computed_by=ComputedBy.OPEN_WEARABLES)
    assert sorted(row.count for row in rows) == [1, 3 if extra else 1]
