from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, WorkoutDetails
from app.services.providers.coros import mcp_parse
from app.services.providers.coros.client import CorosClient
from app.services.providers.coros.strategy import CorosStrategy
from app.utils.exceptions import UnsupportedProviderError
from tests.factories import UserFactory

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


def test_workouts(db: Session) -> None:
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
    with patch.object(CorosClient, "call", side_effect=[{"records": [row, complete]}, {"text": SUMMARY}]) as call:
        assert workouts.load_data(db, str(user.id), start_date="2026-10-03", end_date="2026-10-03") == 1
        call.assert_called_with("queryActivitySummary", labelId="fixture", sportType=9807)
    record = db.query(EventRecord).one()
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
