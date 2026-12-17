from typing import Any

import pytest


@pytest.fixture
def tools() -> dict[str, Any]:
    session = {
        "session_id": "main",
        "start": "2026-03-07T23:00",
        "end": "2026-03-08T07:00",
        "efficiency": 96,
        "sleep_duration_seconds": 24300,
        "stage_durations": {"deep": 4200, "light": 15300, "rem": 4800, "awake": 900},
        "stages": [{"stage": "light", "start": "2026-03-07T23:00", "end": "2026-03-07T23:01"}],
    }
    return {
        "get_device_status": {"timezone": "America/New_York"},
        "get_sleep_sessions": {"sessions": [session]},
        "get_sleep_days": {
            "days": [{"date": "2026-03-08", "score": 80, "heart_rate": 60, "hrv": 41, "respiratory_rate": 13}]
        },
    }
