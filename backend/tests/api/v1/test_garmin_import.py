"""Tests for the API-key route that queues records from a Garmin account export."""

from collections.abc import Generator
from typing import Any
from unittest.mock import ANY, MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.models import DataSource, EventRecord
from app.services.providers.factory import ProviderFactory
from app.services.providers.garmin.webhook_handler import IMPORT_MARKER_KEY
from tests.factories import ApiKeyFactory, UserConnectionFactory, UserFactory
from tests.utils import api_key_headers

IMPORT_ENDPOINT = "/api/v1/providers/garmin/import"
WEBHOOK_ENDPOINT = "/api/v1/providers/garmin/webhooks"
WEBHOOK_HANDLER = "app.services.providers.garmin.webhook_handler"

VALID_CLIENT_ID = "test-client-id"
CLIENT_ID_HEADERS = {"garmin-client-id": VALID_CLIENT_ID}
SLEEPS = [{"userId": "garmin-test-user", "summaryId": "sleep-1"}]

# Written out, not taken from EXPORT_IMPORT_TYPES, so a change to that list fails here.
ALLOWED_TYPES = [
    "activities",
    "moveIQActivities",
    "sleeps",
    "hrv",
    "stressDetails",
    "allDayRespiration",
    "pulseox",
    "bloodPressures",
    "bodyComps",
    "userMetrics",
    "skinTemp",
    "healthSnapshot",
    "epochs",
    "mct",
    "dailies",
]
REJECTED_TYPES = [
    "deregistrations",
    "userPermissionsChange",
    "activityFiles",
    "activityDetails",
    "madeUpType",
    IMPORT_MARKER_KEY,
]


@pytest.fixture(autouse=True)
def _configure_garmin() -> Generator[None, None, None]:
    """Pin the Garmin client id and keep tokenless webhook URLs off."""
    with (
        patch.object(settings, "garmin_client_id", VALID_CLIENT_ID),
        patch.object(settings, "garmin_accept_webhooks_without_token", False),
    ):
        yield


@pytest.fixture
def celery() -> Generator[MagicMock, None, None]:
    with (
        patch(f"{WEBHOOK_HANDLER}.celery_app", autospec=True) as mock,
        patch(f"{WEBHOOK_HANDLER}.store_raw_payload", autospec=True),
    ):
        mock.send_task.return_value.id = "task-1"
        yield mock


@pytest.fixture
def key_headers(db: Session) -> dict[str, str]:
    return api_key_headers(ApiKeyFactory().plain_key)


class TestGarminImportAccepted:
    def test_records_are_queued_like_a_garmin_push(
        self, client: TestClient, celery: MagicMock, key_headers: dict[str, str]
    ) -> None:
        payload = {"sleeps": SLEEPS}

        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json=payload)

        assert response.status_code == 202
        assert response.json() == {"status": "accepted"}
        celery.send_task.assert_called_once_with(
            CeleryTask.PROCESS_WEBHOOK_PUSH,
            args=["garmin", {**payload, IMPORT_MARKER_KEY: True}, ANY],
            queue=CeleryQueue.GARMIN_SYNC,
        )

    @pytest.mark.parametrize("data_type", ALLOWED_TYPES)
    def test_each_export_type_is_accepted(
        self, client: TestClient, celery: MagicMock, key_headers: dict[str, str], data_type: str
    ) -> None:
        payload = {data_type: [{"userId": "garmin-test-user"}]}

        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json=payload)

        assert response.status_code == 202
        celery.send_task.assert_called_once()
        assert celery.send_task.call_args.kwargs["args"][1] == {**payload, IMPORT_MARKER_KEY: True}


class TestGarminImportAuthentication:
    @pytest.mark.parametrize(
        "headers",
        [{}, api_key_headers("sk-not-a-real-key"), CLIENT_ID_HEADERS],
        ids=["no-key", "wrong-key", "client-id-only"],
    )
    def test_request_without_a_valid_key_is_rejected(
        self, client: TestClient, db: Session, celery: MagicMock, headers: dict[str, str]
    ) -> None:
        response = client.post(IMPORT_ENDPOINT, headers=headers, json={"sleeps": SLEEPS})

        assert response.status_code == 401
        celery.send_task.assert_not_called()

    def test_api_key_does_not_open_the_tokenless_webhook(
        self, client: TestClient, celery: MagicMock, key_headers: dict[str, str]
    ) -> None:
        response = client.post(WEBHOOK_ENDPOINT, headers={**key_headers, **CLIENT_ID_HEADERS}, json={"sleeps": SLEEPS})

        assert response.status_code == 401
        celery.send_task.assert_not_called()


class TestGarminImportRejectedBodies:
    @pytest.mark.parametrize("extra", [{}, {"sleeps": SLEEPS}], ids=["alone", "with-sleeps"])
    @pytest.mark.parametrize("data_type", REJECTED_TYPES)
    def test_unsupported_type_rejects_the_whole_body(
        self,
        client: TestClient,
        celery: MagicMock,
        key_headers: dict[str, str],
        data_type: str,
        extra: dict[str, Any],
    ) -> None:
        payload = {**extra, data_type: [{"userId": "garmin-test-user"}]}

        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json=payload)

        assert response.status_code == 422
        assert data_type not in response.text
        assert "garmin-test-user" not in response.text
        celery.send_task.assert_not_called()

    def test_marker_itself_is_refused(self, client: TestClient, celery: MagicMock, key_headers: dict[str, str]) -> None:
        """The route's own marker (value true) is no way in either."""
        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json={"sleeps": SLEEPS, IMPORT_MARKER_KEY: True})

        assert response.status_code == 422
        celery.send_task.assert_not_called()

    @pytest.mark.parametrize("body", [SLEEPS, {"sleeps": SLEEPS[0]}], ids=["list", "type-mapped-to-object"])
    def test_malformed_body_is_rejected(
        self, client: TestClient, celery: MagicMock, key_headers: dict[str, str], body: Any
    ) -> None:
        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json=body)

        assert response.status_code == 422
        celery.send_task.assert_not_called()


class TestGarminImportEndToEnd:
    def test_queued_record_is_stored_for_the_connected_user(
        self, client: TestClient, db: Session, celery: MagicMock, key_headers: dict[str, str]
    ) -> None:
        """What the route queues is what the worker can process."""
        user = UserFactory()
        UserConnectionFactory(user=user, provider="garmin", provider_user_id="garmin-test-user")
        sleep = {
            "userId": "garmin-test-user",
            "summaryId": "sleep-import-1",
            "calendarDate": "2026-01-13",
            "startTimeInSeconds": 1768290000,
            "durationInSeconds": 28800,
            "startTimeOffsetInSeconds": 3600,
            "validation": "AUTO_TENTATIVE",
        }

        response = client.post(IMPORT_ENDPOINT, headers=key_headers, json={"sleeps": [sleep]})
        assert response.status_code == 202
        provider, payload, trace_id = celery.send_task.call_args.kwargs["args"]
        handler = ProviderFactory().get_provider(provider).webhooks
        assert handler is not None
        result = handler.process_payload(db, payload, trace_id)

        assert result["errors"] == []
        records = (
            db.query(EventRecord)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user.id)
            .all()
        )
        assert [(r.category, r.external_id) for r in records] == [("sleep", "sleep-import-1")]
