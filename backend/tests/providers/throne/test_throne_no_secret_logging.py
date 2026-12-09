import logging

import httpx
import pytest
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.services.providers.base_strategy import InvalidApiKeyError, ProviderUnavailableError
from app.services.providers.throne.data_247 import ThroneSyncRetryableError
from app.services.providers.throne.strategy import ThroneStrategy
from tests.factories import ApiKeyFactory, UserFactory
from tests.providers.throne.conftest import TEST_TOKEN, wire_strategy
from tests.providers.throne.test_throne_247 import connection_for, run_sync
from tests.utils import api_key_headers


def test_sentinel_token_never_reaches_logs_sentry_or_http_response(
    client: TestClient,
    db: Session,
    strategy: ThroneStrategy,
    mocker: MockerFixture,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sentry_events = []
    mocker.patch("sentry_sdk.capture_exception", side_effect=lambda exc: sentry_events.append(repr(exc)))
    mocker.patch("sentry_sdk.capture_message", side_effect=lambda msg: sentry_events.append(str(msg)))
    app_logger = logging.getLogger("app")
    app_logger.addHandler(caplog.handler)
    caplog.set_level(logging.DEBUG)
    mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")

    responses = [
        httpx.Response(401, json={"code": "UNAUTHENTICATED", "message": TEST_TOKEN}),
        httpx.Response(429, json={"code": "RESOURCE_EXHAUSTED", "message": TEST_TOKEN}, headers={"Retry-After": "5"}),
        httpx.Response(500, json={"code": "INTERNAL", "message": TEST_TOKEN}),
    ]

    def connect_response(request: httpx.Request) -> httpx.Response:
        return responses.pop(0) if len(responses) > 1 else responses[0]

    wire_strategy(strategy, connect_response, [])
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    user = UserFactory()

    expected = [InvalidApiKeyError, ProviderUnavailableError, ProviderUnavailableError]
    for error in expected:
        with pytest.raises(error):
            strategy.connect_with_api_key(db, user.id, TEST_TOKEN)

    # A successful connect response is the only HTTP response contract here; it must not echo either form.
    wire_strategy(strategy, lambda request: httpx.Response(200, json={"id": "throne-user-1"}), [])
    response = client.post(
        f"/api/v1/users/{user.id}/connections/throne",
        json={"api_key": TEST_TOKEN},
        headers=api_key_headers(ApiKeyFactory().plain_key),
    )
    assert response.status_code == 201

    # Drive sync failures with response bodies that deliberately contain the sentinel.
    sync_user = UserFactory()
    connection_for(db, sync_user)
    failing = [
        httpx.Response(429, json={"message": TEST_TOKEN}, headers={"Retry-After": "5"}),
        httpx.Response(401, json={"message": TEST_TOKEN}),
    ]
    wire_strategy(strategy, lambda request: failing.pop(0) if len(failing) > 1 else failing[0], [])
    mocker.patch("app.integrations.celery.tasks.sync_vendor_data.apply_async")
    with pytest.raises(ThroneSyncRetryableError):
        run_sync(db, strategy, sync_user)
    run_sync(db, strategy, sync_user)

    app_logger.removeHandler(caplog.handler)
    log_output = caplog.text + "".join(record.getMessage() for record in caplog.records)
    assert TEST_TOKEN not in log_output
    assert TEST_TOKEN not in "".join(sentry_events)
    assert TEST_TOKEN not in response.text
