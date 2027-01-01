from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.integrations import rollup_queue
from app.models import DataSource, SeriesSample
from app.models.archival_setting import ArchivalSetting
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.services.apple_device_totals_service import apple_device_totals
from app.services.signal_gaps_service import signal_gaps
from tests.factories import ApiKeyFactory, DataSourceFactory, UserFactory, provider_day
from tests.utils import api_key_headers

BASE = datetime(2025, 3, 10, tzinfo=UTC)
DATE = BASE.date()
DAY = timedelta(days=1)
HR = SeriesType.heart_rate
MET = SeriesType.physical_effort
STEPS = SeriesType.steps
DISTANCE = SeriesType.distance_walking_running


def at(hour: int, minute: int = 0) -> datetime:
    return BASE + timedelta(hours=hour, minutes=minute)


def sample(
    db: Session,
    source: DataSource,
    stamp: datetime,
    series: SeriesType = HR,
    *,
    offset: str | None = "+00:00",
    seconds: int | None = None,
    value: int = 1,
) -> None:
    db.add(
        SeriesSample(
            data_source_id=source.id,
            recorded_at=stamp,
            zone_offset=offset,
            window_seconds=seconds,
            value=Decimal(value),
            series_type_definition_id=get_series_type_id(series),
        )
    )
    db.flush()


@pytest.mark.parametrize("report", ["signal-gaps", "apple-device-totals"])
def test_report_auth_and_dates(client: TestClient, db: Session, report: str) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, source_app_id="com.apple.health.test")
    sample(db, source, at(-1))
    sample(db, source, at(22))
    sample(db, source, at(10), STEPS)
    db.expire_all()  # Reload the stored provider string as a fresh request would.
    url = f"/api/v1/users/{user.id}/summaries/{report}"
    dates = {"start_date": str(DATE), "end_date": str(DATE)}
    headers = api_key_headers(ApiKeyFactory().plain_key)
    assert client.get(url, params=dates).status_code == 401
    response = client.get(url, headers=headers, params=dates)
    assert response.status_code == 200
    assert response.json()["data"][0]["data_source_id"] == str(source.id)
    for days, code in ((-1, 422), (30, 200), (31, 422)):
        assert (
            client.get(url, headers=headers, params={**dates, "end_date": str(DATE + days * DAY)}).status_code == code
        )
    if report == "signal-gaps":
        for minutes, code in ((29, 422), (30, 200), (1440, 200), (1441, 422)):
            assert (
                client.get(url, headers=headers, params={**dates, "min_gap_minutes": str(minutes)}).status_code == code
            )


def test_union_and_exact_signal_times(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-1))
    sample(db, source, at(8), HR)
    sample(db, source, at(8, 40), MET, seconds=600)
    sample(db, source, at(22), HR)
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(22)).data
    assert row.signals == ["heart_rate", "physical_effort"]
    assert row.status == "complete"
    assert row.last_reading_at == at(22)
    assert row.longest_gap_minutes == 790
    assert (row.longest_gap_start, row.longest_gap_end) == (at(8, 50), at(22))
    assert len(row.gaps) == 2
    gap = row.gaps[-1]
    assert (gap.start, gap.end, gap.minutes) == (at(8, 50), at(22), 790)
    assert (gap.last_heart_rate_at, gap.last_met_at) == (at(8), at(8, 40))


def test_cross_midnight_and_pre_range_signal(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-80))
    sample(db, source, at(-40), MET)
    sample(db, source, at(-3), HR, seconds=7200)
    sample(db, source, at(80), MET)
    rows = signal_gaps(db, user.id, DATE - DAY, DATE + DAY, now=at(90)).data
    assert [row.date for row in rows] == [DATE - DAY, DATE, DATE + DAY]
    for row in rows:
        gap = row.gaps[-1]
        assert (gap.start, gap.end, gap.minutes) == (at(-2), at(80), 82 * 60)
        assert (gap.last_heart_rate_at, gap.last_met_at) == (at(-3), at(-40))
    assert rows[1].longest_gap_minutes == 840
    assert (rows[1].longest_gap_start, rows[1].longest_gap_end) == (at(-2), at(80))


def test_pending_until_exact_settlement_and_late_sync(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-1))
    sample(db, source, at(9))
    sample(db, source, at(100))
    (pending,) = signal_gaps(db, user.id, DATE, DATE, now=at(47, 59)).data
    assert pending.status == "pending"
    assert pending.longest_gap_minutes is pending.longest_gap_start is pending.longest_gap_end is None
    assert [g.end for g in pending.gaps] == [at(9)]
    assert pending.last_reading_at == at(9)
    (settled,) = signal_gaps(db, user.id, DATE, DATE, now=at(48)).data
    assert settled.status == "complete"
    assert settled.longest_gap_minutes == 780
    assert (settled.longest_gap_start, settled.longest_gap_end) == (at(9), None)
    assert settled.gaps[-1].end is settled.gaps[-1].minutes is None
    sample(db, source, at(16), MET)
    sample(db, source, at(22), MET)
    (refreshed,) = signal_gaps(db, user.id, DATE, DATE, now=at(48)).data
    assert refreshed.longest_gap_minutes == 420
    assert [gap.end for gap in refreshed.gaps] == [at(9), at(16), at(22), None]


def test_newest_day_settles_at_window_end(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-1), MET, offset="+03:00")
    sample(db, source, at(-5), MET, offset="+03:00")
    sample(db, source, at(19), MET, offset="+03:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(19)).data
    assert row.status == "complete"
    assert row.signals == ["physical_effort"]
    assert (row.window_start, row.window_end) == (at(5), at(19))


def test_shortest_report_threshold_does_not_hide_longest(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-1))
    for hour in range(8, 23):
        sample(db, source, at(hour), seconds=3600)
    (complete,) = signal_gaps(db, user.id, DATE, DATE, now=at(23)).data
    assert complete.longest_gap_minutes == 0
    assert complete.longest_gap_start is complete.longest_gap_end is None
    db.query(SeriesSample).filter_by(recorded_at=at(12)).update({"window_seconds": 2700})
    (row,) = signal_gaps(db, user.id, DATE, DATE, 1440, now=at(23)).data
    assert row.gaps == []
    assert (row.longest_gap_start, row.longest_gap_end, row.longest_gap_minutes) == (at(12, 45), at(13), 15)


def test_slice_carries_furthest_coverage(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-1))
    edge = at(7 * 24)
    sample(db, source, edge - timedelta(minutes=25), MET, seconds=3600)
    sample(db, source, edge - timedelta(minutes=5))
    sample(db, source, edge + timedelta(minutes=5))
    sample(db, source, edge + timedelta(hours=22))
    rows = signal_gaps(db, user.id, DATE, DATE + 7 * DAY, now=edge + timedelta(hours=23)).data
    last = rows[-1]
    assert last.date == DATE + 7 * DAY
    (gap,) = last.gaps
    assert gap.start == edge + timedelta(minutes=35)
    assert gap.last_heart_rate_at == edge + timedelta(minutes=5)
    assert gap.last_met_at == edge - timedelta(minutes=25)


def test_seven_day_check_and_first_reading(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-168))
    rows = signal_gaps(db, user.id, DATE - 8 * DAY, DATE + DAY, now=at(30)).data
    assert rows[0].date == DATE - 7 * DAY
    assert rows[0].status == "not_checked"
    assert rows[-2].status == "pending"
    last = rows[-1]
    assert last.status == "not_checked"
    assert last.longest_gap_minutes is last.longest_gap_start is last.longest_gap_end is None
    assert last.gaps == []


def test_unknown_offset_and_user_fallback(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.OURA)
    sample(db, source, at(-10), offset=None)
    sample(db, source, at(23), offset=None)
    sample(db, DataSourceFactory(), at(10), offset="+03:00")
    sample(db, source, at(99), offset="+01:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(24)).data
    assert row.status == "unknown_time_zone"
    assert row.window_start is row.window_end is row.longest_gap_minutes is None
    assert row.gaps == []
    sample(db, DataSourceFactory(user=user), at(10), STEPS, offset="+05:30")
    (fallback,) = signal_gaps(db, user.id, DATE, DATE, now=at(24)).data
    assert fallback.window_start == at(2, 30)
    sample(db, source, at(12), MET, offset="+02:00")
    (own,) = signal_gaps(db, user.id, DATE, DATE, now=at(24)).data
    assert own.window_start == at(6)


def test_travel_elapsed_utc_and_repeated_boundaries(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-6), offset="+02:00")
    sample(db, source, at(7), offset="+00:00")
    sample(db, source, at(23), offset="-02:00")
    sample(db, source, at(24), offset="-02:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(25)).data
    assert (row.window_start, row.window_end) == (at(6), at(24))
    assert row.longest_gap_minutes == 16 * 60
    assert row.gaps[-1].minutes == 16 * 60


def test_skipped_boundary_uses_post_change_offset(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-2))
    sample(db, source, at(7), offset="+02:00")
    sample(db, source, at(20), offset="+02:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(21)).data
    assert (row.window_start, row.window_end) == (at(6), at(20))
    assert row.status == "complete"


def test_source_and_owner_isolation(db: Session) -> None:
    user = UserFactory()
    sources = [
        DataSourceFactory(user=user, provider=p) for p in (ProviderName.APPLE, ProviderName.APPLE, ProviderName.OURA)
    ]
    detached = DataSourceFactory(user=user)
    detached.user_id = None
    excluded = [
        DataSourceFactory(),
        detached,
        DataSourceFactory(user=user, provider=ProviderName.INTERNAL, source="reconciled"),
    ]
    for i, source in enumerate(sources + excluded):
        sample(db, source, at(-1))
        sample(db, source, at(10 + i))
    sample(db, DataSourceFactory(user=user), at(-1), STEPS)
    sample(db, DataSourceFactory(user=user), at(90))
    rows = signal_gaps(db, user.id, DATE, DATE, now=at(23)).data
    assert [r.data_source_id for r in rows] == sorted(s.id for s in sources)
    assert {r.data_source_id: r.gaps[0].end for r in rows} == {s.id: at(10 + i) for i, s in enumerate(sources)}


@pytest.mark.parametrize("global_cutoff", [True, False])
def test_retention_precedes_other_statuses(db: Session, global_cutoff: bool) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, source_app_id="com.apple.health.test")
    sample(db, source, at(-1))
    sample(db, source, at(12), STEPS)
    sample(db, source, at(36), STEPS)
    if global_cutoff:
        db.merge(ArchivalSetting(id=1, deleted_before=DATE + DAY))
        db.flush()
    else:
        rollup_queue.mark_source_deleted_before(source.id, DATE + DAY)
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(45)).data
    assert row.status == "unavailable"
    assert row.longest_gap_minutes is row.longest_gap_start is row.longest_gap_end is None
    assert row.gaps == []
    (apple,) = apple_device_totals(db, user.id, DATE, DATE + DAY, now=at(45)).data
    assert apple.date == DATE + DAY


def test_apple_own_sources_only(db: Session) -> None:
    user = UserFactory()
    own = DataSourceFactory(user=user, source_app_id="com.apple.health.test")
    other = DataSourceFactory(user=user, provider=ProviderName.OURA, source_app_id="com.apple.health.other")
    detached = DataSourceFactory(user=user, source_app_id="com.apple.health.detached")
    detached.user_id = None
    for source in [own, other, detached, DataSourceFactory(source_app_id="com.apple.health.other")]:
        sample(db, source, at(12), STEPS)
    for app in (None, "com.apple", "com.apple.other", "example.writer"):
        sample(db, DataSourceFactory(user=user, source_app_id=app), at(12), STEPS)
    rows = apple_device_totals(db, user.id, DATE, DATE).data
    assert [row.data_source_id for row in rows] == [own.id]


def test_apple_sample_sums_and_missing_series(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, source_app_id="com.apple.health.device", device_type=None)
    provider_day(db, source, STEPS, DATE, sum=900)
    provider_day(db, source, DISTANCE, DATE, sum=800)
    sample(db, source, at(0), STEPS, seconds=300, value=2)
    sample(db, source, at(0, 1), STEPS, seconds=300, value=4)
    sample(db, source, at(20), DISTANCE, value=0)
    sample(db, source, at(15), SeriesType.distance, value=10)
    sample(db, source, at(24), STEPS, value=0)
    sample(db, source, at(35), STEPS, value=1)
    one, two = apple_device_totals(db, user.id, DATE, DATE + DAY, now=at(30)).data
    assert (one.date, one.steps, one.distance_meters, one.device_type) == (DATE, 6, 0, None)
    assert (two.date, two.steps, two.distance_meters) == (DATE + DAY, 0, None)


def test_apple_devices_separate_and_ranked(db: Session) -> None:
    user = UserFactory()
    phone = DataSourceFactory(user=user, id=UUID(int=1), source_app_id="com.apple.health.phone", device_type="phone")
    watch = DataSourceFactory(user=user, id=UUID(int=3), source_app_id="com.apple.health.watch", device_type="watch")
    second = DataSourceFactory(user=user, id=UUID(int=2), source_app_id="com.apple.health.second", device_type="watch")
    sample(db, watch, at(12), STEPS, value=2)
    sample(db, phone, at(12), STEPS, value=3)
    sample(db, second, at(12), DISTANCE, value=5)
    sample(db, watch, at(36), STEPS)
    rows = apple_device_totals(db, user.id, DATE, DATE + DAY).data
    assert [(r.data_source_id, r.steps, r.distance_meters) for r in rows] == [
        (second.id, None, 5),
        (watch.id, 2, None),
        (phone.id, 3, None),
        (watch.id, 1, None),
    ]


def test_apple_offset_padding_and_same_day_oura(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, source_app_id="com.apple.health.device")
    oura = DataSourceFactory(user=user, provider=ProviderName.OURA)
    sample(db, oura, at(3), MET, offset="+05:00")
    sample(db, oura, at(10), HR, offset="-04:00")
    sample(db, source, at(-14), STEPS, value=2, offset="+14:00")
    sample(db, source, at(-2), STEPS, value=3, offset=None)
    sample(db, source, at(26), STEPS, value=4, offset=None)
    sample(db, source, at(37), STEPS, value=5, offset="-14:00")
    sample(db, source, at(23), DISTANCE, value=6, offset="+02:00")
    (row,) = apple_device_totals(db, user.id, DATE, DATE).data
    assert (row.steps, row.distance_meters) == (14, None)


def test_unplaceable_suppresses_all_possible_dates(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, source_app_id="com.apple.health.device")
    sample(db, DataSourceFactory(user=user, provider=ProviderName.OURA), at(-50), offset="+01:00")
    sample(db, DataSourceFactory(provider=ProviderName.OURA), at(11))
    sample(db, DataSourceFactory(user=user, provider=ProviderName.GARMIN), at(11))
    for hour in (-12, 10, 36, 60):
        sample(db, source, at(hour), STEPS, value=2)
        sample(db, source, at(hour), DISTANCE, value=3)
    sample(db, source, at(12), STEPS, offset=None)
    rows = apple_device_totals(db, user.id, DATE - DAY, DATE + 2 * DAY).data
    assert [r.steps for r in rows] == [None, None, None, 2]
    assert [r.distance_meters for r in rows] == [3] * 4
    sample(db, source, at(12), DISTANCE, offset=None)
    assert apple_device_totals(db, user.id, DATE, DATE).data == []


def test_only_in_range_and_adjacent_signals_label_the_source(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-30), MET)
    sample(db, source, at(-1))
    sample(db, source, at(14))
    sample(db, source, at(26))
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(30)).data
    assert row.signals == ["heart_rate"]
    assert row.last_reading_at == at(26)
    assert row.gaps[0].last_met_at == at(-30)
    sample(db, source, at(25), MET)
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(30)).data
    assert row.signals == ["heart_rate", "physical_effort"]


def test_silent_slice_probes_both_directions(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-48), MET, seconds=60)
    sample(db, source, at(120))
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(130)).data
    (gap,) = row.gaps
    assert (gap.start, gap.end) == (at(-48, 1), at(120))
    assert (gap.last_heart_rate_at, gap.last_met_at) == (None, at(-48))
    assert row.longest_gap_minutes == 840
    assert row.status == "complete"


def test_offset_settlement_and_exact_gap_threshold(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    sample(db, source, at(-6), offset="+05:00")
    sample(db, source, at(4), offset="+05:00")
    sample(db, source, at(4, 30), offset="+05:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, 30, now=at(42, 59)).data
    assert row.status == "pending"
    assert row.gaps[-1].minutes == 30
    (settled,) = signal_gaps(db, user.id, DATE, DATE, 31, now=at(43)).data
    assert settled.status == "complete"
    assert [g.end for g in settled.gaps] == [at(4), None]


def test_latest_offset_across_fallback_sources(db: Session) -> None:
    user = UserFactory()
    signal = DataSourceFactory(user=user)
    sample(db, signal, at(-1), offset=None)
    sample(db, signal, at(23), offset=None)
    first = DataSourceFactory(user=user, provider=ProviderName.OURA)
    second = DataSourceFactory(user=user, provider=ProviderName.OURA)
    sample(db, first, at(1), STEPS, offset="+01:00")
    sample(db, second, at(3), STEPS, offset="+02:00")
    sample(db, first, at(4), STEPS, offset="+01:00")
    (row,) = signal_gaps(db, user.id, DATE, DATE, now=at(24)).data
    assert row.window_start == at(7)
    watch = DataSourceFactory(user=user, source_app_id="com.apple.health.device")
    sample(db, watch, at(22, 30), STEPS, offset=None)
    totals = apple_device_totals(db, user.id, DATE, DATE, now=at(24)).data
    assert [r.steps for r in totals] == [1]
