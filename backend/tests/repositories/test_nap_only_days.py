"""Synthetic sleep summaries for local wake dates with competing sources."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, User
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.repositories import SourceRanking
from app.schemas.enums import ProviderName
from app.services.priority_service import priority_service
from app.services.summaries_service import summaries_service
from tests.factories import ApiKeyFactory, DataSourceFactory, EventRecordFactory, SleepDetailsFactory, UserFactory
from tests.utils import api_key_headers

START = datetime(2025, 4, 1, tzinfo=timezone.utc)
END = START + timedelta(days=3)
HOUR = 3600
RANKING = SourceRanking({ProviderName.OURA: 1, ProviderName.APPLE: 2, ProviderName.GARMIN: 3}, {})


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def oura(user: User) -> DataSource:
    return DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")


@pytest.fixture
def apple(user: User) -> DataSource:
    return DataSourceFactory(user=user, provider=ProviderName.APPLE)


def sleep(
    source: DataSource,
    seconds: int,
    *,
    hour: int = 0,
    nap: bool | None = None,
    net_minutes: int | None = None,
    offset: str = "+00:00",
) -> EventRecord:
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep_session",
        start_datetime=START + timedelta(hours=hour),
        duration_seconds=seconds,
        zone_offset=offset,
    )
    SleepDetailsFactory(event_record=record, is_nap=nap, sleep_total_duration_minutes=net_minutes)
    return record


def summary(db: Session, user: User) -> dict:
    (row,) = EventRecordRepository(EventRecord).get_sleep_summaries(db, user.id, START, END, None, 10, RANKING)
    return row


@pytest.mark.parametrize("count", [1, 2])
def test_naps_only_api(client: TestClient, user: User, oura: DataSource, count: int) -> None:
    for hour in (12, 16)[:count]:
        sleep(oura, 30 * 60, hour=hour, nap=True)
    response = client.get(
        f"/api/v1/users/{user.id}/summaries/sleep",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": START.isoformat(), "end_date": END.isoformat()},
    )
    assert response.status_code == 200
    (day,) = response.json()["data"]
    assert day["duration_minutes"] is None
    assert day["start_time"] is day["end_time"] is None
    assert day["nap_count"] == len(day["sessions"]) == count
    assert day["nap_duration_minutes"] == day["total_duration_minutes"] == 30 * count


def test_full_night_wins_on_local_wake_date(db: Session, user: User, oura: DataSource, apple: DataSource) -> None:
    sleep(oura, HOUR, hour=12, nap=True)
    night = sleep(apple, 8 * HOUR, hour=17, offset="-04:00", net_minutes=420)
    row = summary(db, user)
    assert row["provider"] == ProviderName.APPLE
    assert row["sleep_date"] == START.date()
    assert row["total_duration_minutes"] == 420
    assert [s["record_id"] for s in row["sessions"]] == [night.id]


def test_unflagged_copy_does_not_become_a_night(db: Session, user: User, oura: DataSource, apple: DataSource) -> None:
    sleep(oura, 55 * 60, hour=13, nap=True)
    sleep(apple, 55 * 60, hour=13)
    row = summary(db, user)
    assert row["provider"] == ProviderName.OURA
    assert row["total_duration_minutes"] is None
    assert row["nap_duration_minutes"] == 55


@pytest.mark.parametrize(("minutes", "flag"), [(0, False), (45, None)])
def test_top_main_keeps_priority(
    db: Session, user: User, oura: DataSource, apple: DataSource, minutes: int, flag: bool | None
) -> None:
    sleep(oura, HOUR, nap=flag, net_minutes=minutes)
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, 8 * HOUR)
    row = summary(db, user)
    assert row["provider"] == ProviderName.OURA
    assert row["total_duration_minutes"] == minutes
    assert row["nap_count"] == 1


@pytest.mark.parametrize(
    ("seconds", "net_minutes", "winner"),
    [
        (3 * HOUR - 1, None, ProviderName.OURA),
        (3 * HOUR, None, ProviderName.APPLE),
        (3 * HOUR + 1, None, ProviderName.APPLE),
        (4 * HOUR, 179, ProviderName.OURA),
        (3 * HOUR - 1, 180, ProviderName.OURA),
    ],
)
def test_threshold_before_rounding(
    db: Session,
    user: User,
    oura: DataSource,
    apple: DataSource,
    seconds: int,
    net_minutes: int | None,
    winner: ProviderName,
) -> None:
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, seconds, net_minutes=net_minutes)
    assert summary(db, user)["provider"] == winner


@pytest.mark.parametrize(("hours", "winner"), [(2, ProviderName.GARMIN), (4, ProviderName.APPLE)])
def test_first_qualifying_source(
    db: Session, user: User, oura: DataSource, apple: DataSource, hours: int, winner: ProviderName
) -> None:
    garmin = DataSourceFactory(user=user, provider=ProviderName.GARMIN, source="garmin")
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, hours * HOUR)
    sleep(apple, 2 * HOUR, hour=13, nap=True)
    sleep(garmin, 8 * HOUR)
    assert summary(db, user)["provider"] == winner


@pytest.mark.parametrize(
    ("second_start", "net_minutes", "winner"),
    [(1, 100, ProviderName.OURA), (1, 120, ProviderName.APPLE), (3, 90, ProviderName.APPLE)],
)
def test_only_uncovered_net_sleep_counts(
    db: Session,
    user: User,
    oura: DataSource,
    apple: DataSource,
    second_start: int,
    net_minutes: int,
    winner: ProviderName,
) -> None:
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, 2 * HOUR, net_minutes=net_minutes)
    sleep(apple, 2 * HOUR, hour=second_start, net_minutes=net_minutes)
    assert summary(db, user)["provider"] == winner


def test_separate_devices_cannot_combine(db: Session, user: User, oura: DataSource, apple: DataSource) -> None:
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, 2 * HOUR)
    sleep(DataSourceFactory(user=user, provider=ProviderName.APPLE), 2 * HOUR, hour=3)
    assert summary(db, user)["provider"] == ProviderName.OURA


def test_overlapping_copies_capped_per_session(db: Session, user: User, oura: DataSource, apple: DataSource) -> None:
    sleep(oura, HOUR, hour=12, nap=True)
    sleep(apple, HOUR, net_minutes=180)
    sleep(apple, HOUR - 1, net_minutes=60)
    sleep(apple, HOUR, hour=4)
    assert summary(db, user)["provider"] == ProviderName.OURA


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_page_forward_and_back(
    db: Session, user: User, oura: DataSource, apple: DataSource, monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    monkeypatch.setattr(priority_service, "get_source_ranking", lambda db: RANKING)
    for hour in (0, 24, 48):
        sleep(oura, HOUR, hour=hour + 12, nap=True)
        sleep(apple, 6 * HOUR, hour=hour)

    first = summaries_service.get_sleep_summaries(db, user.id, START, END, None, 2, order)
    assert first.pagination.next_cursor
    second = summaries_service.get_sleep_summaries(db, user.id, START, END, first.pagination.next_cursor, 2, order)
    assert second.pagination.next_cursor is None
    assert second.pagination.previous_cursor
    back = summaries_service.get_sleep_summaries(db, user.id, START, END, second.pagination.previous_cursor, 2, order)
    assert back.data == first.data
    assert back.pagination.previous_cursor is None
    assert len(first.data) == 2
    days = first.data + second.data
    assert [day.date.day for day in days] == ([1, 2, 3] if order == "asc" else [3, 2, 1])
    assert all(day.source.provider == ProviderName.APPLE for day in days)
