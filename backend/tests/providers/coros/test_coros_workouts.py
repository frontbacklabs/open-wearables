from datetime import UTC, datetime
from unittest.mock import call, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, WorkoutDetails
from app.services.providers.coros import mcp_parse
from app.services.providers.coros.client import CorosClient
from app.services.providers.coros.strategy import CorosStrategy
from app.utils.exceptions import ProviderError, UnsupportedProviderError
from tests.factories import ApiKeyFactory, UserFactory
from tests.utils import api_key_headers

RECORDS = """Sport Records — 2026-09-19 to 2026-10-18 (1 records)

1. Sport(9807) — 2026-10-03
   Duration: 2:12:38 | Distance: 12.03 km
   Average Pace: 11:01 /km"""
SUMMARY = """Sport(9807) Activity Details

Workout Time: 2:12:38
Distance: 12.03 km
Average Pace: 11:01 /km
Average Heart Rate: 76 bpm
Calories: 372 kcal"""


# Synthetic detail shapes. COROS documents the fields, but no example payload.
@pytest.mark.parametrize(
    ("detail", "expected"),
    [
        (
            {"recordingDevice": {"deviceName": " COROS PACE 3 "}, "accessories": ["POD 2"], "gear": ["APEX"]},
            "COROS PACE 3",
        ),
        ({"text": "Recording Device: VERTIX 2S\nSensor: Heart Rate Monitor\nLinked Gear: PACE 3"}, "VERTIX 2S"),
        ({"accessories": ["POD"], "linkedGear": [{"device": "PACE 3"}]}, None),
        ({"parts": [{"device": "APEX 2 Pro"}, {"device": "PACE 3"}]}, None),
        ({"text": "Recording Device: PACE 3\nRecording Device: NOMAD"}, None),
        ({"text": "Linked Gear:\n  Device: PACE 3"}, None),
        ({"text": "Part 1: Device: PACE 3\nPart 2: Device: VERTIX 2"}, None),
        ({"recordingDevice": "COROS DURA"}, "COROS DURA"),
        ({"recordingDevice": "PACE 3 SN12345678"}, None),
        ({"text": "Recording Device: Ryan's PACE 3"}, None),
        ({"recordingDevice": "PACE 3 (Ryan)"}, None),
        (ProviderError("coros"), None),
        (TimeoutError(), None),
    ],
)
def test_workouts(db: Session, client: TestClient, detail: object, expected: str | None) -> None:
    user = UserFactory()
    workouts = CorosStrategy().workouts
    assert workouts
    (row,) = mcp_parse.text_rows(RECORDS)
    assert row["durationSeconds"] == 7958
    complete = dict(
        row,
        labelId="fixture",
        startTimestamp="2026-10-03T08:00:00+02:00",
        endTimestamp="2026-10-03T10:12:38+02:00",
        maxHeartRate=125,
    )
    with patch.object(
        CorosClient, "call", side_effect=[{"records": [row, complete]}, {"text": SUMMARY}, detail]
    ) as calls:
        assert workouts.load_data(db, str(user.id), start_date="2026-10-03", end_date="2026-10-03") == 1
        calls.assert_has_calls(
            [
                call("queryActivitySummary", labelId="fixture", sportType=9807),
                call("queryActivityDetail", labelId="fixture", sportType=9807),
            ]
        )
    record = db.query(EventRecord).one()
    response = client.get(
        f"/api/v1/users/{user.id}/events/workouts",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={"start_date": "2026-10-03T00:00:00Z", "end_date": "2026-10-04T00:00:00Z"},
    )
    assert response.status_code == 200
    (workout,) = response.json()["data"]
    assert workout["source"].get("device") == expected
    if expected == "COROS DURA":
        assert workout["source"]["device_type"] == "bike_computer"
    assert record.external_id == "fixture"
    assert record.type == "other"
    assert record.start_datetime == datetime(2026, 10, 3, 6, tzinfo=UTC)
    assert record.duration_seconds == 7958
    details = db.query(WorkoutDetails).one()
    assert details.distance == 12030
    assert details.energy_burned == 372
    assert details.heart_rate_avg == 76
    assert details.heart_rate_max == 125
    assert workouts._normalize_workout(dict(complete, sportType=100), str(user.id))[0].type == "running"


def test_direct_workout_queries_are_unsupported(db: Session) -> None:
    workouts = CorosStrategy().workouts
    assert workouts
    with pytest.raises(UnsupportedProviderError):
        workouts.get_workouts_from_api(db, "fixture")
    with pytest.raises(UnsupportedProviderError):
        workouts.get_workout_detail_from_api(db, "fixture", "activity")


def test_workout_replay(db: Session) -> None:
    user = UserFactory()
    workouts = CorosStrategy().workouts
    assert workouts
    row = {"labelId": "fixture", "sportType": 100, "start": "2026-10-03T08:00:00Z", "end": "2026-10-03T09:00:00Z"}
    for detail in ({}, {"recording_device": "NOMAD"}, {}):
        with patch.object(CorosClient, "call", side_effect=[{"records": [row]}, {"text": SUMMARY}, detail]):
            assert workouts.load_data(db, user.id, start_date="2026-10-03", end_date="2026-10-03") == 1
    record = db.query(EventRecord).one()
    assert db.query(DataSource).filter_by(id=record.data_source_id).one().device_model == "NOMAD"
