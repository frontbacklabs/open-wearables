"""Sleep summaries and daily totals count overlapping time once. All times and values are invented."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, EventRecordAggregate, User
from app.repositories.event_record_repository import EventRecordRepository
from app.schemas.enums import ComputedBy, ProviderName, SeriesType, get_series_type_id
from app.services.priority_service import priority_service
from tests.factories import DataSourceFactory, EventRecordFactory, SleepDetailsFactory, UserFactory

T0 = datetime(2025, 3, 10, 22, tzinfo=timezone.utc)
WAKE_DATE = date(2025, 3, 11)


def at(hours: float) -> datetime:
    return T0 + timedelta(hours=hours)


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def source(user: User) -> DataSource:
    return DataSourceFactory(user=user, provider=ProviderName.GARMIN, source="garmin", device_model="Invented 1")


def sleep(
    db: Session,
    source: DataSource,
    start: float,
    end: float,
    minutes: tuple[int | None, int | None, int | None, int | None, int | None] = (None,) * 5,
    *,
    in_bed: int | None = None,
    efficiency: int | None = None,
    is_nap: bool | None = False,
    heart_rate: int | None = None,
    created: int = 0,
) -> EventRecord:
    """A stored session; minutes are asleep, deep, light, REM and awake."""
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep_session",
        start_datetime=at(start),
        end_datetime=at(end),
        duration_seconds=round((end - start) * 3600),
        zone_offset="+00:00",
        created_at=at(24) + timedelta(minutes=created),
    )
    fields = ("total_duration", "deep", "light", "rem", "awake")
    SleepDetailsFactory(
        event_record=record,
        **{f"sleep_{name}_minutes": value for name, value in zip(fields, minutes, strict=True)},
        sleep_time_in_bed_minutes=in_bed,
        sleep_efficiency_score=efficiency,
        is_nap=is_nap,
        sleep_stages=[{"stage": "light", "start_time": at(start).isoformat(), "end_time": at(end).isoformat()}],
    )
    if heart_rate is not None:
        db.add(
            EventRecordAggregate(
                id=uuid4(),
                record_id=record.id,
                series_type_definition_id=get_series_type_id(SeriesType.heart_rate),
                computed_by=ComputedBy.PROVIDER,
                avg=Decimal(heart_rate),
                count=1,
            )
        )
        db.flush()
    return record


def summary(db: Session, user: User) -> dict[str, Any]:
    (row,) = EventRecordRepository(EventRecord).get_sleep_summaries(
        db, user.id, at(-22), at(50), None, 10, priority_service.get_source_ranking(db)
    )
    return row


def minutes_of(row: dict[str, Any]) -> tuple[int | None, ...]:
    return tuple(row[f"{name}_minutes"] for name in ("total_duration", "deep", "light", "rem", "awake"))


def day_total(db: Session, user: User) -> tuple[int | None, float | None]:
    (row,) = EventRecordRepository.daily_sleep_totals(db, user.id, WAKE_DATE, WAKE_DATE)
    return row["sleep_duration_seconds"], row["sleep_efficiency_percent"]


def test_three_stored_copies_of_a_night_read_as_one(db: Session, user: User, source: DataSource) -> None:
    sleep(db, source, 0, 7, (400, 50, 300, 50, 20), in_bed=420, efficiency=70, heart_rate=90)
    night = sleep(db, source, 0, 8, (450, 90, 270, 90, 30), in_bed=480, efficiency=94, heart_rate=50)
    sleep(db, source, 0.5, 7.5, (410, 60, 290, 60, 10), in_bed=420, efficiency=60, heart_rate=80)

    row = summary(db, user)

    assert minutes_of(row) == (450, 90, 270, 90, 30)
    assert (row["time_in_bed_minutes"], row["efficiency_percent"]) == (480, 94.0)
    assert [(s["record_id"], s["duration_minutes"]) for s in row["sessions"]] == [(night.id, 450)]
    assert row["sessions"][0]["sleep_stages"][0]["end_time"] == at(8).isoformat()
    assert (row["min_start_time"], row["max_end_time"], row["avg_hr"]) == (at(0), at(8), 50.0)
    assert day_total(db, user) == (450 * 60, 94.0)


def test_two_sleeps_overlapping_by_minutes_lose_only_those(db: Session, user: User, source: DataSource) -> None:
    """The second one's first 6 of 120 minutes lie in the first: it counts for 95 %."""
    sleep(db, source, 0, 6, (340, 60, 200, 80, 20), in_bed=360, efficiency=90, heart_rate=50)
    sleep(db, source, 5.9, 7.9, (100, 20, 60, 20, 20), in_bed=120, efficiency=80, heart_rate=60)

    row = summary(db, user)

    assert minutes_of(row) == (435, 79, 257, 99, 39)
    assert row["time_in_bed_minutes"] == 474
    assert row["efficiency_percent"] == pytest.approx((90 * 360 + 80 * 114) / 474)
    # Both stay with their own length; the vitals are weighted by what each counts for
    assert [s["duration_minutes"] for s in row["sessions"]] == [340, 100]
    assert row["avg_hr"] == pytest.approx((50 * 340 + 60 * 95) / 435)
    assert day_total(db, user) == (435 * 60, 87.6)


def test_a_value_no_counted_session_reports_stays_unreported(db: Session, user: User, source: DataSource) -> None:
    sleep(db, source, 0, 8, (450, None, None, None, None), efficiency=None)
    sleep(db, source, 0, 7, (400, 50, 300, 50, 20), in_bed=420, efficiency=70)

    row = summary(db, user)

    assert minutes_of(row) == (450, None, None, None, None)
    assert (row["time_in_bed_minutes"], row["efficiency_percent"]) == (None, None)
    assert day_total(db, user) == (450 * 60, None)


def test_three_mutually_overlapping_sleeps(db: Session, user: User, source: DataSource) -> None:
    """0-4 h counts in full, 4-6 h of 3-6 h, and nothing is left of 2-5 h."""
    sleep(db, source, 0, 4, (240, None, None, None, None))
    sleep(db, source, 3, 6, (180, None, None, None, None))
    sleep(db, source, 2, 5, (150, None, None, None, None))

    row = summary(db, user)

    assert row["total_duration_minutes"] == 360
    assert [s["start_time"] for s in row["sessions"]] == [at(0), at(3)]


@pytest.mark.parametrize("newer_first", [True, False])
def test_of_equally_long_copies_the_most_recently_created_counts(
    db: Session, user: User, source: DataSource, newer_first: bool
) -> None:
    sleep(db, source, 0, 8, (420, 70, None, None, None), created=1 if newer_first else 0)
    sleep(db, source, 0.5, 8, (420, 90, None, None, None), created=0 if newer_first else 1)

    # The older one counts for the half hour the newer does not cover, if any
    assert summary(db, user)["deep_minutes"] == (70 if newer_first else round(90 + 70 / 16))


def test_overlapping_naps_count_once_and_never_against_the_night(db: Session, user: User, source: DataSource) -> None:
    sleep(db, source, 0, 8, (450, None, None, None, None))
    sleep(db, source, 7.5, 8.5, (60, None, None, None, None), is_nap=True)
    sleep(db, source, 16, 17, (60, None, None, None, None), is_nap=True)
    sleep(db, source, 16, 16.5, (30, None, None, None, None), is_nap=True)

    row = summary(db, user)

    assert (row["total_duration_minutes"], row["nap_count"], row["nap_duration_minutes"]) == (450, 2, 120)
    assert [s["is_nap"] for s in row["sessions"]] == [False, True, True]


@pytest.mark.parametrize(
    ("extra_seconds", "minutes"),
    [
        (14.5, 180),  # 29 seconds together
        (14.8, 180),  # 29.6: not to 30 seconds first and then up to a minute
        (15, 181),  # half a minute together, though neither part reaches it
        (20, 181),
    ],
)
def test_counted_seconds_round_once_to_the_nearest_minute(
    db: Session, user: User, source: DataSource, extra_seconds: float, minutes: int
) -> None:
    """A three-hour session, and two that add only the seconds before its start and after its end."""
    extra = extra_seconds / 3600
    for start, is_nap in ((2, False), (14, True)):
        sleep(db, source, start, start + 3, is_nap=is_nap)
        sleep(db, source, start - extra, start + 1, is_nap=is_nap)
        sleep(db, source, start + 2, start + 3 + extra, is_nap=is_nap)

    row = summary(db, user)

    assert (row["total_duration_minutes"], row["nap_duration_minutes"]) == (minutes, minutes)


def test_copies_from_another_device_are_another_group(db: Session, user: User, source: DataSource) -> None:
    """One of the two is picked for the night, and neither reduces the other."""
    twin = DataSourceFactory(user=user, provider=ProviderName.GARMIN, source="garmin", device_model="Invented 2")
    sleep(db, source, 0, 8, (450, None, None, None, None))
    sleep(db, twin, 0, 7, (400, None, None, None, None))

    assert summary(db, user)["total_duration_minutes"] in (450, 400)
    totals = EventRecordRepository.daily_sleep_totals(db, user.id, WAKE_DATE, WAKE_DATE)
    assert sorted(t["sleep_duration_seconds"] for t in totals) == [400 * 60, 450 * 60]


def test_without_overlap_everything_reads_as_before(db: Session, user: User, source: DataSource) -> None:
    """Touching sleeps, unreported stages, a missing flag and a nap. The same values come out of the code before."""
    first = sleep(db, source, 0, 4, (229, None, 150, None, 7), in_bed=None, efficiency=91, heart_rate=52)
    second = sleep(db, source, 4, 7.55, (200, None, 120, None, None), in_bed=213, efficiency=85, is_nap=None)
    nap = sleep(db, source, 16, 16.51, (30, None, None, None, None), is_nap=True)

    row = summary(db, user)

    assert row.pop("record_id") == min(first.id, second.id, nap.id, key=str)
    assert [s.pop("record_id") for s in row["sessions"]] == [first.id, second.id, nap.id]
    assert row == {
        "sleep_date": WAKE_DATE,
        "min_start_time": at(0),
        "max_end_time": at(7.55),
        "total_duration_minutes": 429,
        "provider": "garmin",
        "source": "garmin",
        "device_model": "Invented 1",
        "device_type": "watch",
        "time_in_bed_minutes": 213,
        "deep_minutes": None,
        "light_minutes": 270,
        "rem_minutes": None,
        "awake_minutes": 7,
        "efficiency_percent": (91 * 14400 + 85 * 12780) / 27180,
        "nap_count": 1,
        "nap_duration_minutes": 31,
        "sessions": [
            {
                "start_time": at(start),
                "end_time": at(end),
                "zone_offset": "+00:00",
                "duration_minutes": minutes,
                "sleep_latency_seconds": None,
                "is_nap": is_nap,
                "sleep_stages": None
                if is_nap
                else [{"stage": "light", "start_time": at(start).isoformat(), "end_time": at(end).isoformat()}],
            }
            for start, end, minutes, is_nap in ((0, 4, 229, False), (4, 7.55, 200, False), (16, 16.51, 31, True))
        ],
        "avg_hr": 52.0,
        "resting_hr": None,
        "avg_hrv_sdnn": None,
        "avg_hrv_rmssd": None,
        "avg_resp": None,
        "avg_breathing_disturbances": None,
        "avg_spo2": None,
    }
    assert day_total(db, user) == (429 * 60, 88.2)
