from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock, patch

from sqlalchemy.orm import Session

from app.models import EventRecord, SeriesAggregate, SleepDetails
from app.schemas.enums import SeriesType
from app.schemas.model_crud.activities.event_record_detail import EventRecordDetailCreate
from app.services.providers.eight_sleep.strategy import EightSleepStrategy
from app.services.providers.mcp_common.client import MCPClient
from tests.factories import UserFactory

END = datetime(2026, 3, 9, tzinfo=UTC)


def test_sync(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = EightSleepStrategy().data_247
    assert data is not None
    with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]) as call:
        for first in (True, False):
            result = data.load_and_save_all(db, str(user.id), end_time=END, is_first_sync=first)
            assert result.outcomes["sleep"].rows_written == 1
        assert call.call_count == 6
        assert call.call_args_list[-1].kwargs == dict(start_date="2026-03-05", end_date="2026-03-08")
    record = db.query(EventRecord).one()
    assert record.external_id == "main"
    assert record.start_datetime == datetime(2026, 3, 8, 4, tzinfo=UTC)
    assert record.end_datetime == datetime(2026, 3, 8, 11, tzinfo=UTC)
    detail = db.query(SleepDetails).one()
    assert detail.sleep_total_duration_minutes == 405
    assert detail.sleep_time_in_bed_minutes == 420
    assert (
        detail.sleep_deep_minutes,
        detail.sleep_light_minutes,
        detail.sleep_rem_minutes,
        detail.sleep_awake_minutes,
    ) == (70, 255, 80, 15)
    assert detail.sleep_stages
    assert detail.sleep_stages[0]["stage"] == "light"
    assert sorted(float(r.avg) for r in db.query(SeriesAggregate) if r.avg is not None) == [13, 41, 60]


def test_nap_and_missing_fields(tools: dict[str, Any]) -> None:
    data = EightSleepStrategy().data_247
    assert data is not None
    day = tools["get_sleep_sessions"]
    day["sessions"][0].update(stages=None, stage_durations=None)
    tools["get_sleep_days"]["days"][0]["hrv"] = None
    day["sessions"].extend(
        [None, {"session_id": "nap", "is_nap": True, "start": "2026-03-08T14:00", "end": "2026-03-08T14:30"}]
    )
    with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]):
        night = data.process_sleep_data(MagicMock(), "test", END, END)[0]["night"]
        assert len(night.sessions) == 2
        assert night.sessions[1].nap
        assert not night.sessions[0].stages
        assert SeriesType.heart_rate_variability_rmssd not in night.averages
    with patch.object(MCPClient, "call", return_value={}):
        assert data.process_sleep_data(MagicMock(), "test", END, END) == []


def test_durations_round_to_the_nearest_minute(tools: dict[str, Any]) -> None:
    data = EightSleepStrategy().data_247
    assert data is not None
    raw = tools["get_sleep_sessions"]["sessions"][0]
    durations = {"deep": 3630, "light": 14430, "rem": 5430, "awake": 1230}

    def detail_of(**changes: Any) -> EventRecordDetailCreate:
        raw.update(stages=None, stage_durations=durations, **changes)
        with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]):
            session = data.process_sleep_data(MagicMock(), "test", END, END)[0]["night"].sessions[0]
        return session.records("test", "eight_sleep", "Eight Sleep")[1]

    detail = detail_of(sleep_duration_seconds=24030)
    assert detail.sleep_total_duration_minutes == 401
    assert (detail.sleep_deep_minutes, detail.sleep_light_minutes, detail.sleep_rem_minutes) == (61, 241, 91)
    assert detail.sleep_awake_minutes == 21

    # Without a reported total, the phases are summed before rounding: 23490 seconds.
    assert detail_of(sleep_duration_seconds=None).sleep_total_duration_minutes == 392


def test_complete_timeline_without_rem(tools: dict[str, Any]) -> None:
    data = EightSleepStrategy().data_247
    assert data is not None
    raw = tools["get_sleep_sessions"]["sessions"][0]
    raw.update(
        sleep_duration_seconds=None,
        stage_durations=None,
        stages=[
            {"stage": "light", "start": "2026-03-07T23:00", "end": "2026-03-08T06:30"},
            {"stage": "awake", "start": "2026-03-08T06:30", "end": "2026-03-08T07:00"},
        ],
    )
    with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]):
        session = data.process_sleep_data(MagicMock(), "test", END, END)[0]["night"].sessions[0]
    _, detail = session.records("test", "eight_sleep", "Eight Sleep")
    assert detail.sleep_total_duration_minutes == 390
    session.minutes = {"deep": 60, "light": 250, "rem": 70, "awake": 40}
    _, revised = session.records("test", "eight_sleep", "Eight Sleep")
    assert revised.sleep_total_duration_minutes == 380
