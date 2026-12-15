from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, Mock

import httpx
import pytest
import respx
from kombu.exceptions import OperationalError
from pytest_mock import MockerFixture
from redis import ConnectionError as RedisConnectionError
from sqlalchemy.orm import Session

import app.integrations.celery.tasks.webhook_push_task as task
from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.constants.google_health_endpoints import LIST_ENDPOINT
from app.schemas.sync_status import SyncStatus
from app.services.providers import api_client
from app.services.providers.google_health import webhook_handler, webhook_window
from app.services.providers.google_health.strategy import GoogleHealthStrategy
from app.utils.exceptions import ProviderRateLimitError

USER_ID = "firebase-profile"
HEALTH_ID = "google-profile"
BEGIN = datetime(2026, 11, 12, 8, tzinfo=timezone.utc)
GLUCOSE = "blood-glucose"


def _notification(
    start: int = 0, end: int = 10, data_type: str = GLUCOSE, *, operation: str = "UPSERT", health_id: str = HEALTH_ID
) -> dict[str, Any]:
    return {
        "data": {
            "healthUserId": health_id,
            "operation": operation,
            "dataType": data_type,
            "intervals": [
                {
                    "physicalTimeInterval": {
                        "startTime": (BEGIN + timedelta(seconds=start)).isoformat(),
                        "endTime": (BEGIN + timedelta(seconds=end)).isoformat(),
                    }
                }
            ],
        }
    }


def _url(data_type: str = GLUCOSE) -> str:
    return "https://health.googleapis.com" + LIST_ENDPOINT.format(data_type=data_type)


@pytest.fixture
def setup(mocker: MockerFixture) -> tuple[GoogleHealthStrategy, MagicMock, Mock, Mock]:
    strategy = GoogleHealthStrategy()
    handler = strategy.webhooks
    handler.connection_repo = MagicMock()
    connection = MagicMock(user_id=USER_ID)
    handler.connection_repo.get_by_provider_user_id.side_effect = lambda db, provider, hid: (
        connection if hid == HEALTH_ID else None
    )
    db = MagicMock(spec=Session, info={})
    mocker.patch.object(task, "SessionLocal").return_value.__enter__.return_value = db
    mocker.patch.object(task.ProviderFactory, "get_provider", return_value=strategy)
    mocker.patch.object(settings, "google_use_reconcile", False)
    mocker.patch.object(strategy.data_247.settings_repo, "get_data_granularity", return_value=None)
    mocker.patch.object(api_client, "get_valid_token", return_value="fake-access-token")
    mocker.patch("app.services.providers.google_health.data_247.store_raw_payload")
    schedule = mocker.patch.object(webhook_window.celery_app, "send_task")
    emit = mocker.patch.object(task.sync_status_service, "emit_webhook_delivered")
    return strategy, db, schedule, emit


def test_fifteen_notifications_fetch_the_union_once(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    strategy, db, schedule, emit = setup
    route = respx_mock.get(_url()).respond(200, json={"dataPoints": []})
    log = mocker.patch.object(webhook_handler.logger, "info")
    for i in reversed(range(15)):
        task.process_webhook_push("google_health", _notification(i, i + 5), "trace")

    emit.assert_not_called()
    assert route.call_count == 0
    schedule.assert_called_once()
    assert schedule.call_args.args == (CeleryTask.PROCESS_GOOGLE_COALESCED_WEBHOOK,)
    assert schedule.call_args.kwargs["countdown"] == 60
    assert schedule.call_args.kwargs["queue"] == CeleryQueue.WEBHOOK_SYNC
    args = schedule.call_args.kwargs["args"]
    before = datetime.now(timezone.utc)
    assert task.process_google_coalesced_webhook(*args)["status"] == "processed"
    after = datetime.now(timezone.utc)
    assert task.process_google_coalesced_webhook(*args) == {"status": "skipped", "reason": "empty_window"}
    assert route.call_count == 1
    assert route.calls.last.request.url.params["filter"] == (
        'blood_glucose.sample_time.physical_time >= "2026-11-12T08:00:00Z" AND '
        'blood_glucose.sample_time.physical_time < "2026-11-12T08:00:19Z"'
    )
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_called_once()
    assert before <= strategy.webhooks.connection_repo.advance_last_synced_at.call_args.args[2] <= after
    assert log.call_count == 2
    start_log = log.call_args_list[0]
    assert start_log.args == ("Starting Google webhook fetch",)
    assert start_log.kwargs["span_hours"] == 19 / 3600
    assert start_log.kwargs["coalesced"] == 15
    assert log.call_args.args[0] == "Google webhook notification processed"
    assert log.call_args.kwargs["coalesced"] == 15
    emit.assert_called_once()
    assert db.commit.called


def test_different_data_types_have_separate_fetches(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter
) -> None:
    _, _, schedule, emit = setup
    glucose = respx_mock.get(_url()).respond(200, json={})
    distance = respx_mock.get(_url("distance")).respond(200, json={})
    task.process_webhook_push("google_health", [_notification(), _notification(data_type="distance")], "trace")
    assert schedule.call_count == 2
    for call in schedule.call_args_list:
        task.process_google_coalesced_webhook(*call.kwargs["args"])
    assert glucose.call_count == 1
    assert distance.call_count == 1
    assert emit.call_count == 2


def test_retry_after_merges_new_arrivals_and_stale_tasks_cannot_fetch(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    strategy, _, schedule, emit = setup
    sleep = mocker.patch.object(api_client.time, "sleep")
    task.process_webhook_push("google_health", _notification(5, 10), "trace")
    original_args = schedule.call_args.kwargs["args"]

    def throttle(request: httpx.Request) -> httpx.Response:
        assert "08:00:05Z" in request.url.params["filter"]
        task.process_webhook_push("google_health", _notification(0, 7), "during-fetch")
        assert schedule.call_count == 1
        assert task.process_google_coalesced_webhook(*original_args)["reason"] == "empty_window"
        return httpx.Response(429, headers={"Retry-After": "120"})

    route = respx_mock.get(_url()).mock(side_effect=throttle)
    assert task.process_google_coalesced_webhook(*original_args)["status"] == "rescheduled"
    assert route.call_count == 1
    sleep.assert_not_called()
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_not_called()
    emit.assert_not_called()
    assert schedule.call_count == 2
    assert schedule.call_args.kwargs["countdown"] >= 120
    retry_args = schedule.call_args.kwargs["args"]
    assert retry_args[-1] == 1
    task.process_webhook_push("google_health", _notification(8, 20), "during-backoff")
    assert schedule.call_count == 2
    assert task.process_google_coalesced_webhook(*original_args)["reason"] == "empty_window"
    route.respond(200, json={})
    assert task.process_google_coalesced_webhook(*retry_args)["status"] == "processed"
    assert route.call_count == 2
    assert route.calls.last.request.url.params["filter"] == (
        'blood_glucose.sample_time.physical_time >= "2026-11-12T08:00:00Z" AND '
        'blood_glucose.sample_time.physical_time < "2026-11-12T08:00:20Z"'
    )
    emit.assert_called_once()
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_called_once()


def test_give_up_reports_one_failure_and_leaves_the_cursor_unchanged(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    strategy, _, schedule, emit = setup
    mocker.patch.object(settings, "google_health_webhook_max_rate_limit_retries", 1)
    log = mocker.patch.object(webhook_handler.logger, "error")
    route = respx_mock.get(_url()).respond(429)
    task.process_webhook_push("google_health", _notification(), "trace")
    assert task.process_google_coalesced_webhook(*schedule.call_args.kwargs["args"])["status"] == "rescheduled"
    assert 30 <= schedule.call_args.kwargs["countdown"] <= 60
    emit.assert_not_called()
    log.assert_not_called()

    assert task.process_google_coalesced_webhook(*schedule.call_args.kwargs["args"])["status"] == "error"
    assert schedule.call_count == 2
    assert route.call_count == 2
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_not_called()
    emit.assert_called_once_with(
        USER_ID,
        "google_health",
        status=SyncStatus.FAILED,
        error="Google Health API error (status 429)",
        message="webhook blood-glucose",
    )
    log.assert_called_once()
    assert log.call_args.args == ("Google webhook notification failed",)


def test_lost_claim_is_adopted_by_the_next_notification(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    _, _, schedule, emit = setup
    route = respx_mock.get(_url()).respond(200, json={})
    task.process_webhook_push("google_health", _notification(0, 10), "trace")
    user_id, data_type, generation, _ = schedule.call_args.kwargs["args"]
    store = webhook_window.GoogleWebhookWindowStore(user_id, data_type)
    # The worker claims the window and dies before finishing.
    assert store.take(generation, "task-1") is not None
    assert store.take(generation, "task-2") is None
    redelivered = store.take(generation, "task-1")
    assert redelivered is not None
    assert redelivered.start == BEGIN

    task.process_webhook_push("google_health", _notification(20, 30), "while-claim-live")
    assert schedule.call_count == 1

    mocker.patch.object(webhook_window, "_STALE_AFTER", timedelta(seconds=-1))
    # Second redelivery drops the original claim but takes the buffered notification.
    fresh = store.take(generation, "task-1")
    assert fresh is not None
    assert fresh.start == BEGIN + timedelta(seconds=20)
    task.process_webhook_push("google_health", _notification(40, 50), "after-lease")
    assert schedule.call_count == 2
    adopted_args = schedule.call_args.kwargs["args"]
    assert adopted_args[2] != generation
    assert task.process_google_coalesced_webhook(*adopted_args)["status"] == "processed"
    assert route.call_count == 1
    assert route.calls.last.request.url.params["filter"] == (
        'blood_glucose.sample_time.physical_time >= "2026-11-12T08:00:20Z" AND '
        'blood_glucose.sample_time.physical_time < "2026-11-12T08:00:50Z"'
    )
    emit.assert_called_once()


def test_failed_publish_keeps_the_window_for_the_next_notification(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    _, _, schedule, _ = setup
    log = mocker.patch.object(task.logger, "error")
    task.process_webhook_push("google_health", _notification(0, 10), "trace")
    first_args = schedule.call_args.kwargs["args"]
    route = respx_mock.get(_url()).respond(429, headers={"Retry-After": "120"})
    schedule.side_effect = OperationalError("broker down")
    task.process_google_coalesced_webhook(*first_args)
    assert schedule.call_count == 2
    log.assert_any_call(
        "Could not schedule the pending Google webhook window", exc_info=mocker.ANY, provider="google_health"
    )

    schedule.side_effect = None
    task.process_webhook_push("google_health", _notification(20, 30), "after-outage")
    assert schedule.call_count == 3
    assert schedule.call_args.kwargs["countdown"] >= 119
    route.respond(200, json={})
    assert task.process_google_coalesced_webhook(*schedule.call_args.kwargs["args"])["status"] == "processed"
    assert route.calls.last.request.url.params["filter"] == (
        'blood_glucose.sample_time.physical_time >= "2026-11-12T08:00:00Z" AND '
        'blood_glucose.sample_time.physical_time < "2026-11-12T08:00:30Z"'
    )


def test_final_throttle_cooldown_delays_the_next_notification(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    _, _, schedule, _ = setup
    mocker.patch.object(settings, "google_health_webhook_max_rate_limit_retries", 0)
    respx_mock.get(_url()).respond(429, headers={"Retry-After": "300"})
    task.process_webhook_push("google_health", _notification(), "trace")
    assert task.process_google_coalesced_webhook(*schedule.call_args.kwargs["args"])["status"] == "error"
    assert schedule.call_count == 1

    task.process_webhook_push("google_health", _notification(20, 30), "after-give-up")
    assert schedule.call_count == 2
    assert 299 <= schedule.call_args.kwargs["countdown"] <= 300
    task.process_webhook_push("google_health", _notification(20, 30, "distance"), "other-type")
    assert schedule.call_args.kwargs["countdown"] == 60


def test_exponential_backoff_is_capped_without_retry_after() -> None:
    assert 450 <= task._google_retry_countdown(ProviderRateLimitError("google_health"), 100) <= 900


def test_redis_outage_fetches_inline(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    strategy, _, schedule, emit = setup
    mocker.patch.object(webhook_window, "get_redis_client", side_effect=RedisConnectionError)
    mocker.patch.object(api_client, "get_redis_client", side_effect=RedisConnectionError)
    route = respx_mock.get(_url()).respond(200, json={})
    result = task.process_webhook_push("google_health", _notification(), "trace")
    assert result["results"][0]["status"] == "processed"
    assert route.call_count == 1
    schedule.assert_not_called()
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_called_once()
    emit.assert_called_once()


def test_delete_unknown_user_and_no_interval_do_not_queue(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], mocker: MockerFixture
) -> None:
    strategy, _, schedule, _ = setup
    fetch = mocker.spy(strategy.webhooks, "_fetch_and_save")
    no_interval = _notification()
    no_interval["data"]["intervals"] = []
    result = task.process_webhook_push(
        "google_health", [_notification(operation="DELETE"), _notification(health_id="unknown"), no_interval], "trace"
    )
    assert result["results"] == [
        {"status": "ignored", "reason": "delete_operation"},
        {"status": "user_not_found", "health_user_id": "unknown", "data_type": GLUCOSE},
        {"status": "ignored", "reason": "no_interval", "user_id": USER_ID},
    ]
    schedule.assert_not_called()
    fetch.assert_not_called()
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_not_called()


def test_clip_merged_window_without_advancing_pull_cursor(
    setup: tuple[GoogleHealthStrategy, MagicMock, Mock, Mock], mocker: MockerFixture
) -> None:
    strategy, db, schedule, _ = setup
    fetch = mocker.patch.object(strategy.webhooks, "_fetch_and_save", return_value=1)
    warning = mocker.patch.object(webhook_handler.logger, "warning")
    seconds = 30 * 86400
    task.process_webhook_push("google_health", _notification(), "trace")
    task.process_webhook_push("google_health", _notification(seconds - 10, seconds), "trace")
    assert task.process_google_coalesced_webhook(*schedule.call_args.kwargs["args"])["status"] == "processed"
    end = BEGIN + timedelta(days=30)
    fetch.assert_called_once_with(db, USER_ID, GLUCOSE, end - timedelta(hours=48), end)
    strategy.webhooks.connection_repo.advance_last_synced_at.assert_not_called()
    warning.assert_called_once_with(
        "Google webhook window clipped",
        provider="google_health",
        user_id=USER_ID,
        data_type=GLUCOSE,
        original_span_hours=720,
        clipped_span_hours=48,
        coalesced=2,
    )


def test_stale_legacy_claim_recovered_once_then_dropped(mocker: MockerFixture) -> None:
    store = webhook_window.GoogleWebhookWindowStore(USER_ID, GLUCOSE)
    error = mocker.patch.object(webhook_window.logger, "error")
    mocker.patch.object(webhook_window, "_STALE_AFTER", timedelta(seconds=-1))
    original = webhook_window.GoogleWebhookWindow(
        start=BEGIN, end=BEGIN + timedelta(hours=1), provider_user_id=HEALTH_ID, trace_id="trace"
    )
    legacy = webhook_window._PendingWindow(
        generation="old",
        window=None,
        inflight=original,
        claimed=True,
        stale_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )
    webhook_window.get_redis_client().set(store.key, legacy.model_dump_json(exclude={"recoveries"}))
    fresh = original.model_copy(update={"start": BEGIN + timedelta(minutes=30)})
    first = store.merge(fresh, 0)
    assert first is not None
    assert store.take(first[0], "first") == fresh.merge(original)
    second = store.merge(fresh, 0)
    assert second is not None
    assert store.take(second[0], "second") == fresh
    error.assert_called_once_with(
        "Dropping Google webhook window after repeated lost fetches",
        provider="google_health",
        user_id=USER_ID,
        data_type=GLUCOSE,
        span_hours=1,
        recoveries=1,
    )
    assert store.take(second[0], "second") == fresh
    assert store.take(second[0], "second") is None
    assert webhook_window.get_redis_client().get(store.key) is None
