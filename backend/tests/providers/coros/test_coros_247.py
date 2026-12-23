from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, HealthScore, SeriesAggregate, SeriesSample, SleepDetails
from app.services.providers.coros import mapping, mcp_parse
from app.services.providers.coros.client import CorosClient
from app.services.providers.coros.strategy import CorosStrategy
from app.utils.exceptions import ProviderError
from tests.factories import UserFactory

END = datetime(2026, 10, 15, tzinfo=UTC)
OVERVIEW = """Sleep Overview

2026-10-15
Sleep Score: 91
Daily Sleep: 7h 57min (incl. naps)
Main Sleep (asleep): 7h 57min
Deep Sleep Ratio: 27%
Light Sleep Ratio: 41%
REM Ratio: 31%
Awake Time: 5 min
Main Sleep Window: 2026-10-15 00:28 - 2026-10-15 08:30
Naps Total: 0 min"""


def test_documented_text_and_structured_precedence() -> None:
    client = CorosClient(MagicMock(), "test", MagicMock(provider_name="coros"))
    client.request_id = 1  # Skip the handshake when mocking the transport.
    content = [{"type": "text", "text": OVERVIEW}]
    with patch.object(
        client,
        "_post",
        side_effect=[
            {"content": content},
            {"content": content, "structuredContent": {"days": []}},
        ],
    ):
        (row,) = client.records("querySleepOverview", END, END)
        assert list(client.records("querySleepOverview", END, END)) == []
    data = CorosStrategy().data_247
    assert data
    night = data.normalize_sleep(row, "test")["night"]
    (session,) = night.sessions
    assert night.score == 91
    assert session.asleep_minutes == 477
    assert session.minutes == {"awake": 5, "deep": 129, "light": 196, "rem": 148}
    assert session.start.astimezone(UTC) == END + timedelta(minutes=28)


def test_paging_and_history() -> None:
    client = CorosClient(MagicMock(), "test", MagicMock(provider_name="coros"))
    with patch.object(client, "call", return_value={"days": []}) as call:
        list(client.records("querySleepHrv", END - timedelta(days=90), END))
        assert [c.kwargs["startDate"] for c in call.call_args_list] == [
            "20260916",
            "20260923",
            "20260930",
            "20261007",
            "20261014",
        ]
        assert call.call_args.kwargs["endDate"] == "20261015"
    with patch.object(
        client,
        "call",
        side_effect=[
            {"text": "2026-10-15\n01:00 60 - 62/63+12\nNext cursor: a+b="},
            {"samples": [], "nextCursor": "a+b="},
        ],
    ) as call:
        pages = client.records("queryHeartRateTimeSeries", END, END)
        assert [next(pages)["timestamp"] for _ in range(3)] == [
            "2026-10-15T01:00:00",
            "2026-10-15T01:02:00",
            "2026-10-15T01:02:12",
        ]
        with pytest.raises(ProviderError):
            list(pages)
        assert call.call_args.kwargs == {"cursor": "a+b="}


@pytest.mark.parametrize(("stage_zone", "hour"), [(None, "22"), ("America/Los_Angeles", "20")])
def test_sync(db: Session, stage_zone: str | None, hour: str) -> None:
    user = UserFactory()
    data = CorosStrategy().data_247
    assert data
    tools = {
        "queryDevices": {"devices": []},
        "querySleepOverview": {
            "timezone": "America/Chicago",
            "days": [
                {
                    "date": "20261015",
                    "sleepScore": 78,
                    "mainSleep": {"start": "2026-10-14T22:00", "end": "2026-10-15T06:00", "asleepMinutes": 455},
                    "naps": [None, {"start": "2026-10-15T13:00", "end": "2026-10-15T13:30", "durationMinutes": 30}],
                }
            ],
        },
        "querySleepStages": {
            "timezone": stage_zone,
            "stages": [{"start": f"2026-10-14T{hour}:00", "end": f"2026-10-14T{hour}:31", "stage": "deep"}],
        },
        "queryDailyHealthData": {
            "date": "20261015",
            "steps": 321,
            "activeCalories": 30,
            "totalCalories": 1500,
            "averageHeartRate": 68,
            "restingHeartRate": 55,
            "stress": 22,
        },
        "querySleepHrv": {"date": "20261015", "averageHrv": 41},
        "queryHeartRateTimeSeries": {"samples": [None, {"timestamp": "2026-10-15T10:30:00Z", "heartRate": 74}]},
    }
    with patch.object(CorosClient, "call", side_effect=lambda name, **kwargs: tools[name]):
        for _ in range(2):
            result = data.load_and_save_all(db, str(user.id), END, END)
            assert not result.failures
    assert db.query(EventRecord).count() == 2
    main = db.query(SleepDetails).filter_by(is_nap=False).one()
    assert main.sleep_deep_minutes == 31
    assert main.sleep_total_duration_minutes == 455
    assert db.query(SleepDetails).filter_by(is_nap=True).count() == 1
    assert db.query(HealthScore).one().value == 78
    assert db.query(SeriesAggregate).count() == 6
    assert db.query(SeriesSample).one().value == 74


def test_malformed_fields() -> None:
    assert mapping.daily({"date": "20261015", "steps": "NaN", "activeCalories": {}, "hrv": float("inf")}, "test") == []
    assert mapping.heart_rate({"timestamp": 10**30, "heartRate": []}, "test") is None
    assert list(mcp_parse.text_rows("unrecognized")) == []
