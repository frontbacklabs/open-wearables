"""A summary's provider is also Ren's unit of erasure."""

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.orm import Session

from app.models import DataSource, User
from app.repositories import DataSourceRepository
from app.schemas.enums import ProviderName
from app.services.priority_service import priority_service
from app.services.summaries_service import SummariesService
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    SeriesTypeDefinitionFactory,
    SleepDetailsFactory,
    UserFactory,
)

OURA = ProviderName.OURA
COROS = ProviderName.COROS
GARMIN = ProviderName.GARMIN
START = datetime(2026, 1, 2, tzinfo=timezone.utc)
END = START + timedelta(days=3)


def _device(user: User, provider: ProviderName, model: str = "watch") -> DataSource:
    return DataSourceFactory(user=user, provider=provider, source=provider.value, device_model=model)


def _sample(source: DataSource, metric: str, value: int, day: int = 0) -> None:
    series = getattr(SeriesTypeDefinitionFactory, f"get_or_create_{metric}")()
    DataPointSeriesFactory(
        data_source=source, series_type=series, value=value, recorded_at=START + timedelta(days=day, hours=2)
    )


def _night(source: DataSource, day: int = 0) -> None:
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep",
        start_datetime=START + timedelta(days=day),
        duration_seconds=8 * 3600,
        zone_offset="+00:00",
    )
    SleepDetailsFactory(event_record=record, sleep_efficiency_score=93)


def _readings(source: DataSource, day: int = 0) -> None:
    for metric, value in (
        ("steps", 9876),
        ("energy", 432),
        ("total_energy", 2432),
        ("heart_rate", 151),
        ("resting_heart_rate", 61),
        ("heart_rate_variability_rmssd", 47),
    ):
        _sample(source, metric, value, day)


def _rank(db: Session, *providers: ProviderName) -> None:
    for rank, provider in enumerate(providers, 1):
        priority_service.update_provider_priority(db, provider, rank)


@pytest.mark.parametrize(("winner", "donor"), [(OURA, COROS), (COROS, OURA)])
def test_activity_keeps_only_the_winners_steps(db: Session, winner: ProviderName, donor: ProviderName) -> None:
    _rank(db, winner, donor)
    user = UserFactory()
    _sample(_device(user, winner), "steps", 1234)
    _readings(_device(user, donor))
    (row,) = SummariesService().get_activity_summaries(db, user.id, START, END, None, 10).data
    assert (row.source.provider, row.steps) == (winner, 1234)
    assert (row.active_calories_kcal, row.total_calories_kcal, row.heart_rate) == (None, None, None)


def test_activity_skips_coros_and_uses_the_next_watch(db: Session) -> None:
    _rank(db, OURA, COROS, GARMIN)
    user = UserFactory()
    _sample(_device(user, OURA), "steps", 1234)
    _readings(_device(user, COROS))
    _sample(_device(user, GARMIN), "heart_rate", 72)
    (row,) = SummariesService().get_activity_summaries(db, user.id, START, END, None, 10).data
    assert (row.source.provider, row.steps) == (OURA, 1234)
    assert row.heart_rate is not None
    assert row.heart_rate.avg_bpm == 72
    assert row.active_calories_kcal is None


def test_matching_source_and_model_do_not_pool_minutes(db: Session) -> None:
    _rank(db, ProviderName.APPLE, COROS)
    user = UserFactory()
    apple = DataSourceFactory(user=user, provider=ProviderName.APPLE, source="coros", device_model="watch")
    _sample(apple, "steps", 5)
    _readings(_device(user, COROS))
    (row,) = SummariesService().get_activity_summaries(db, user.id, START, END, None, 10).data
    assert row.source.provider == ProviderName.APPLE
    assert (row.active_minutes, row.sedentary_minutes, row.intensity_minutes) == (0, 1, None)


@pytest.mark.parametrize(("winner", "donor"), [(OURA, COROS), (COROS, OURA)])
def test_recovery_keeps_vitals_and_sleep_separate(db: Session, winner: ProviderName, donor: ProviderName) -> None:
    _rank(db, winner, donor)
    user = UserFactory()
    _sample(_device(user, winner), "heart_rate_variability_sdnn", 36)
    other = _device(user, donor)
    _readings(other)
    _night(other)
    (row,) = SummariesService().get_recovery_summaries(db, user.id, START, END, None, 10).data
    assert (row.source.provider, row.avg_hrv_sdnn_ms) == (winner, 36)
    assert (row.resting_heart_rate_bpm, row.avg_hrv_rmssd_ms) == (None, None)
    assert (row.sleep_duration_seconds, row.sleep_efficiency_percent) == (None, None)


@pytest.mark.parametrize(("winner", "donor"), [(OURA, COROS), (COROS, OURA)])
def test_sleep_ignores_other_providers_samples(db: Session, winner: ProviderName, donor: ProviderName) -> None:
    user = UserFactory()
    _night(_device(user, winner))
    _readings(_device(user, donor))
    (row,) = SummariesService().get_sleep_summaries(db, user.id, START, END, None, 10).data
    assert row.source.provider == winner
    assert (row.avg_heart_rate_bpm, row.avg_hrv_rmssd_ms, row.resting_heart_rate_bpm) == (None, None, None)


def test_sleep_averages_only_eligible_devices(db: Session) -> None:
    user = UserFactory()
    _night(_device(user, OURA))
    _readings(_device(user, COROS))
    garmin = _device(user, GARMIN)
    _sample(garmin, "heart_rate", 72)
    _sample(garmin, "heart_rate_variability_rmssd", 38)
    (row,) = SummariesService().get_sleep_summaries(db, user.id, START, END, None, 10).data
    assert (row.source.provider, row.avg_heart_rate_bpm, row.avg_hrv_rmssd_ms) == (OURA, 72, 38)


@pytest.mark.parametrize(("winner", "donor"), [(OURA, GARMIN), (COROS, COROS)])
def test_eligible_devices_still_fill_all_three_summaries(
    db: Session, winner: ProviderName, donor: ProviderName
) -> None:
    _rank(db, winner, donor)
    user = UserFactory()
    first = _device(user, winner, "a")
    second = _device(user, donor, "b")
    _sample(first, "steps", 1234)
    _night(first)
    _readings(second)
    service = SummariesService()
    (activity,) = service.get_activity_summaries(db, user.id, START, END, None, 10).data
    (recovery,) = service.get_recovery_summaries(db, user.id, START, END, None, 10).data
    (sleep,) = service.get_sleep_summaries(db, user.id, START, END, None, 10).data
    assert all(row.source.provider == winner for row in (activity, recovery, sleep))
    assert (activity.steps, activity.active_calories_kcal, activity.total_calories_kcal) == (1234, 432, 2432)
    assert activity.heart_rate is not None
    assert activity.heart_rate.avg_bpm == 151
    assert (recovery.resting_heart_rate_bpm, recovery.avg_hrv_rmssd_ms) == (61, 47)
    assert (sleep.avg_heart_rate_bpm, sleep.avg_hrv_rmssd_ms) == (151, 47)


def _summaries(db: Session, user: User) -> dict[str, list[dict]]:
    service = SummariesService()
    return {
        name: [row.model_dump(mode="json") for row in read(db, user.id, START, END, None, 10).data]
        for name, read in (
            ("activity", service.get_activity_summaries),
            ("sleep", service.get_sleep_summaries),
            ("recovery", service.get_recovery_summaries),
        )
    }


def test_disconnect_preserves_every_oura_row(db: Session) -> None:
    _rank(db, OURA, COROS)
    user, control = UserFactory(), UserFactory()
    for owner in (user, control):
        oura = _device(owner, OURA)
        for day in (0, 1):
            _sample(oura, "steps", 1234 + day, day)
            _sample(oura, "heart_rate_variability_sdnn", 36 + day, day)
            _night(oura, day)
    coros = _device(user, COROS)
    for day in (0, 1, 2):
        _readings(coros, day)
    _night(coros, 2)  # A COROS-only day exercises deletion alongside the shared days.

    before = _summaries(db, user)
    assert DataSourceRepository(DataSource).delete_user_provider_data(db, user.id, COROS) == 1
    after = _summaries(db, user)
    assert after == _summaries(db, control)
    for name, rows in before.items():
        assert len(rows) == 3
        assert len(after[name]) == 2
        assert [row for row in rows if row["source"]["provider"] == OURA] == after[name]
