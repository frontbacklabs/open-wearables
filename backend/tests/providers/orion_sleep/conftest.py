from typing import Any

import pytest


@pytest.fixture
def tools() -> dict[str, Any]:
    night = {
        "score": 80,
        "sessions": [{"session_id": "main", "start": "2026-03-07T23:00", "end": "2026-03-08T07:00"}],
        "metrics": {
            "sleep_duration": {
                "value": 405,
                "deep": 70,
                "light": 255,
                "rem": 80,
                "awake": 15,
                "sessions": {"main": ["light", "light", "deep"]},
            },
            "heart_rate": {"sessions": {"main": [60, 61]}},
            "hrv": {"value": 41},
            "breath_rate": {"value": 13},
            "breathing_disturbances": {"value": 60, "sessions": {"main": [False, True, True]}},
        },
    }
    return {"get_insights": {"timezone": "America/New_York", "granularities": {"day": {"data": {"2026-03-08": night}}}}}
