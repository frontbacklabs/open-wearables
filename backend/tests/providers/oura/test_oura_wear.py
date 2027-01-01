from datetime import UTC, datetime

from sqlalchemy.orm import Session

from app.models import EventRecordAggregate, SeriesAggregate, SeriesSample
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.strategy import OuraStrategy
from tests.factories import UserFactory


def test_non_wear_follows_steps_on_resync(db: Session) -> None:
    user = UserFactory()
    handler = OuraStrategy().data_247
    assert isinstance(handler, Oura247Data)
    activity = {"id": "daily", "day": "2024-05-02", "timestamp": "2024-05-02T04:00:00+02:00", "steps": 10}
    for seconds in (600, 0, 0):
        normalized = handler.normalize_activity_samples([{**activity, "non_wear_time": seconds}], user.id)
        assert normalized[0]["non_wear_time"] == [{**normalized[0]["steps"][0], "value": seconds}]
        handler.save_activity_data(db, user.id, normalized)
        db.expire_all()
        total = db.query(SeriesAggregate).filter_by(series_type_definition_id=950).one()
        assert total.period_start == datetime(2024, 5, 1, 22, tzinfo=UTC)
        assert total.zone_offset == "+02:00"
        assert total.sum == seconds
    assert db.query(SeriesSample).count() == 0


def test_sleep_alert_absence_false_and_resync(db: Session) -> None:
    user = UserFactory()
    handler = OuraStrategy().data_247
    assert isinstance(handler, Oura247Data)
    sleep = {
        "id": "sleep-a",
        "day": "2024-05-02",
        "type": "long_sleep",
        "bedtime_start": "2024-05-01T23:00:00+02:00",
        "bedtime_end": "2024-05-02T05:00:00+02:00",
        "time_in_bed": 21600,
    }
    alerts = db.query(EventRecordAggregate).filter_by(series_type_definition_id=951)
    handler.save_sleep_data(db, user.id, handler.normalize_sleeps([sleep], user.id))
    assert alerts.count() == 0
    for flag in (False, True, False):
        items = handler.normalize_sleeps([{**sleep, "low_battery_alert": flag}], user.id)
        handler.save_sleep_data(db, user.id, items)
        db.expire_all()
        assert alerts.one().max == int(flag)
    later = {
        **sleep,
        "id": "sleep-b",
        "bedtime_start": "2024-05-02T05:05:00+02:00",
        "bedtime_end": "2024-05-02T06:05:00+02:00",
        "time_in_bed": 3600,
        "low_battery_alert": True,
    }
    handler.save_sleep_data(
        db, user.id, handler.normalize_sleeps([{**sleep, "low_battery_alert": False}, later], user.id)
    )
    db.expire_all()
    assert alerts.one().max == 1
    handler.save_sleep_data(db, user.id, handler.normalize_sleeps([sleep], user.id))
    assert alerts.count() == 0
    assert db.query(SeriesSample).count() == 0
