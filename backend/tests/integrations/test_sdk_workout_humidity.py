"""Workout humidity from the mobile SDK is stored as a percentage from 0 to 100."""

from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, EventRecordAggregate, SeriesSample, WorkoutDetails
from app.schemas.enums import SeriesType, get_series_type_id
from app.services.sdk import import_service as import_module
from app.services.sdk.import_service import ImportService
from tests.factories import UserFactory

HUMIDITY = get_series_type_id(SeriesType.weather_humidity)
TEMPERATURE = get_series_type_id(SeriesType.weather_temperature)


def _payload(humidity: float) -> dict[str, Any]:
    return {
        "provider": "apple",
        "sdkVersion": "1.0.0",
        "syncTimestamp": "2025-04-10T12:00:00Z",
        "data": {
            "records": [],
            "sleep": [],
            "workouts": [
                {
                    "id": "0B5C7C0E-3C57-4E0B-9B43-0A4F5C1E7D11",
                    "type": "running",
                    "startDate": "2025-03-25T17:00:00Z",
                    "endDate": "2025-03-25T18:00:00Z",
                    "source": {"name": "Test Apple Watch", "bundleIdentifier": "com.apple.health"},
                    "values": [
                        {"type": "distance", "unit": "m", "value": 5000},
                        {"type": "weatherHumidity", "unit": "%", "value": humidity},
                        {"type": "weatherTemperature", "unit": "degC", "value": 101},
                    ],
                }
            ],
        },
    }


def _averages(db: Session) -> dict[int, Decimal | None]:
    db.expire_all()
    weather = db.query(EventRecordAggregate).filter(
        EventRecordAggregate.series_type_definition_id.in_((HUMIDITY, TEMPERATURE))
    )
    return {row.series_type_definition_id: row.avg for row in weather}


@pytest.mark.parametrize(
    ("sent", "stored"),
    [
        (6600, "66"),
        (4550, "45.5"),
        (10000, "100"),
        (100.5, "1.005"),
        (100, "100"),
        (66, "66"),
        (0.5, "0.5"),
        (0, "0"),
    ],
)
def test_humidity_is_stored_as_a_percentage(db: Session, sent: float, stored: str) -> None:
    ImportService().load_data(db, _payload(sent), str(UserFactory().id))

    # Only humidity is scaled: the temperature next to it stays as sent, even above 100.
    assert _averages(db) == {HUMIDITY: Decimal(stored), TEMPERATURE: Decimal("101")}
    assert db.query(SeriesSample).filter(SeriesSample.series_type_definition_id == HUMIDITY).count() == 0


@pytest.mark.parametrize("sent", [10001, 660000, -1, -6600, float("nan"), float("inf")])
def test_impossible_humidity_is_skipped_and_the_workout_kept(
    db: Session, sent: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    warnings: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(import_module.logger, "warning", lambda message, **fields: warnings.append((message, fields)))

    result = ImportService().load_data(db, _payload(sent), str(UserFactory().id))

    assert result["workouts_saved"] == 1
    assert _averages(db) == {TEMPERATURE: Decimal("101")}
    details = db.query(WorkoutDetails).join(EventRecord, EventRecord.id == WorkoutDetails.record_id).one()
    assert details.distance == Decimal("5000")
    # The log names the source, never the health value.
    assert warnings == [("Skipped workout humidity outside 0-100%", {"provider": "apple"})]


def test_a_workout_sent_again_corrects_the_stored_value(db: Session) -> None:
    user_id = str(UserFactory().id)
    ImportService().load_data(db, _payload(6600), user_id)
    db.query(EventRecordAggregate).filter(EventRecordAggregate.series_type_definition_id == HUMIDITY).update(
        {EventRecordAggregate.avg: Decimal("6600")}
    )
    db.commit()

    ImportService().load_data(db, _payload(6600), user_id)
    assert _averages(db)[HUMIDITY] == Decimal("66")

    ImportService().load_data(db, _payload(66), user_id)
    assert _averages(db)[HUMIDITY] == Decimal("66")
