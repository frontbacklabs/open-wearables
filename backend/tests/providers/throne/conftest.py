from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from app.config import settings
from app.services.providers.throne.client import ThroneClient
from app.services.providers.throne.strategy import ThroneStrategy

TEST_TOKEN = "thr_pat_live_TESTONLY_sentinel_9f27d0"
TEST_KEY = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="  # test-only all-zero Fernet key


def session_json(
    session_id: str = "session-1",
    *,
    start: str = "2026-01-10T12:00:00",
    updated: str = "2026-01-10T12:05:00",
    session_type: str = "THRONE_DEVICE",
    has_stool: bool = True,
    has_urination: bool = True,
    scores: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "id": session_id,
        "userId": "throne-user-1",
        "created": start,
        "updated": updated,
        "startTime": start,
        "endTime": "2026-01-10T12:10:00",
        "status": "DONE",
        "type": session_type,
        "hasStool": has_stool,
        "hasUrination": has_urination,
        "scores": scores
        if scores is not None
        else {
            "gutHealthScore": 71.5,
            "hydrationScore": 63.0,
            "bathroomHabitsScore": 3,
            "bristolStoolScale": 4,
        },
    }


@pytest.fixture(autouse=True)
def throne_encryption_key(monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setattr(settings, "throne_token_encryption_key", SecretStr(TEST_KEY))
    monkeypatch.setattr(settings, "throne_requests_per_minute", 1000)
    return TEST_KEY


@pytest.fixture
def strategy() -> ThroneStrategy:
    return ThroneStrategy()


def wire_strategy(
    strategy: ThroneStrategy, handler: Callable[[httpx.Request], httpx.Response], requests: list[httpx.Request]
) -> None:
    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    client = ThroneClient(
        base_url=settings.throne_api_base_url,
        requests_per_minute=1000,
        transport=httpx.MockTransport(record),
    )
    strategy.client = client
    strategy.data_247.client = client  # type: ignore[union-attr]


def list_response(sessions: list[dict[str, Any]], next_token: str | None = None) -> httpx.Response:
    return httpx.Response(200, json={"sessions": sessions, "nextPageToken": next_token})


NOW = datetime(2026, 1, 20, tzinfo=timezone.utc)
