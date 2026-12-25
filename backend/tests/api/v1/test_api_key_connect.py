"""Generic API-key connect flow tests, without a concrete provider implementation."""

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.database import DbSession
from app.models import UserConnection
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.auth import ConnectionStatus, LiveSyncMode
from app.schemas.model_crud.user_management import UserConnectionCreate
from app.services.providers.base_strategy import (
    InvalidApiKeyError,
    ProviderCapabilities,
    ProviderRateLimitedError,
    ProviderUnavailableError,
)
from tests.factories import ApiKeyFactory, UserFactory
from tests.utils import api_key_headers

TEST_API_KEY = "thr_pat_live_TESTONLY_generic_connect"


class DummyApiKeyStrategy:
    """Smallest strategy shape the connect endpoint and response enrichment use."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.connect_calls: list[tuple[str, str]] = []
        self.capabilities = ProviderCapabilities(rest_pull=True, api_key_connect=True)
        self.name = "garmin"
        self.icon_url = "/static/provider-icons/garmin.svg"
        self.default_live_sync_mode = LiveSyncMode.PULL

    def connect_with_api_key(self, db: DbSession, user_id: str, api_key: str) -> UserConnection:
        self.connect_calls.append((user_id, api_key))
        if self.error:
            raise self.error
        repo = UserConnectionRepository()
        existing = repo.get_by_user_and_provider(db, user_id, self.name)
        if existing:
            existing.access_token = api_key
            existing.status = ConnectionStatus.ACTIVE
            existing.updated_at = datetime.now(timezone.utc)
            db.add(existing)
            db.commit()
            db.refresh(existing)
            return existing
        return repo.create(
            db,
            UserConnectionCreate(
                user_id=user_id,
                provider=self.name,
                provider_user_id="dummy-provider-user",
                access_token=api_key,
                refresh_token=None,
                token_expires_at=None,
            ),
        )


@pytest.fixture(autouse=True)
def backfill_delay(mocker: MockerFixture) -> MagicMock:
    """Keep the connect endpoint's historical backfill off the broker."""
    return mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")


@pytest.fixture
def dummy_strategy(mocker: MockerFixture) -> DummyApiKeyStrategy:
    strategy = DummyApiKeyStrategy()
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    return strategy


def _headers() -> dict[str, str]:
    return api_key_headers(ApiKeyFactory().plain_key)


class TestApiKeyConnectEndpoint:
    def test_connect_creates_connection_and_queues_backfill(
        self,
        client: TestClient,
        db: Session,
        dummy_strategy: DummyApiKeyStrategy,
        backfill_delay: MagicMock,
    ) -> None:
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 201, response.text
        body = response.json()
        assert body["provider"] == "garmin"
        assert body["provider_user_id"] == "dummy-provider-user"
        assert body["rest_pull"] is True
        assert TEST_API_KEY not in response.text
        assert dummy_strategy.connect_calls == [(user.id, TEST_API_KEY)]

        connection = (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user.id, UserConnection.provider == "garmin")
            .one()
        )
        assert connection.status == ConnectionStatus.ACTIVE
        assert connection.last_synced_at is not None
        backfill_delay.assert_called_once()
        assert backfill_delay.call_args.kwargs["user_id"] == str(user.id)
        assert backfill_delay.call_args.kwargs["providers"] == ["garmin"]
        assert backfill_delay.call_args.kwargs["is_historical"] is True

    def test_reconnect_rotates_key_without_duplicate_row(
        self,
        client: TestClient,
        db: Session,
        dummy_strategy: DummyApiKeyStrategy,
    ) -> None:
        user = UserFactory()
        rotated = "thr_pat_live_TESTONLY_rotated"

        first = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )
        second = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": rotated},
            headers=_headers(),
        )

        assert first.status_code == 201
        assert second.status_code == 201
        connections = (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user.id, UserConnection.provider == "garmin")
            .all()
        )
        assert len(connections) == 1
        assert connections[0].access_token == rotated

    def test_invalid_key_returns_400_and_stores_nothing(
        self,
        client: TestClient,
        db: Session,
        mocker: MockerFixture,
    ) -> None:
        strategy = DummyApiKeyStrategy(error=InvalidApiKeyError("provider rejected the API key"))
        mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 400
        assert TEST_API_KEY not in response.text
        assert (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user.id, UserConnection.provider == "garmin")
            .count()
            == 0
        )

    def test_provider_unavailable_returns_502_and_stores_nothing(
        self,
        client: TestClient,
        db: Session,
        mocker: MockerFixture,
    ) -> None:
        strategy = DummyApiKeyStrategy(error=ProviderUnavailableError("provider returned HTTP 500"))
        mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 502
        assert "Retry-After" not in response.headers
        assert TEST_API_KEY not in response.text
        assert (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user.id, UserConnection.provider == "garmin")
            .count()
            == 0
        )

    @pytest.mark.parametrize(
        ("retry_after", "header"),
        [
            pytest.param(17, "17", id="whole-seconds"),
            pytest.param(0.4, "1", id="fraction-rounds-up"),
            pytest.param(None, None, id="unknown-wait"),
        ],
    )
    def test_provider_rate_limit_returns_429_and_stores_nothing(
        self,
        client: TestClient,
        db: Session,
        mocker: MockerFixture,
        retry_after: float | None,
        header: str | None,
    ) -> None:
        strategy = DummyApiKeyStrategy(error=ProviderRateLimitedError("provider is rate limited", retry_after))
        mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 429
        assert response.json()["detail"] == "provider is rate limited"
        assert response.headers.get("Retry-After") == header
        assert TEST_API_KEY not in response.text
        assert (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user.id, UserConnection.provider == "garmin")
            .count()
            == 0
        )

    def test_oauth_provider_rejects_api_key_connect(self, client: TestClient, db: Session) -> None:
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 400
        assert "does not support API-key connect" in response.json()["detail"]

    def test_internal_provider_rejects_api_key_connect(self, client: TestClient, db: Session) -> None:
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/internal",
            json={"api_key": TEST_API_KEY},
            headers=_headers(),
        )

        assert response.status_code == 400
        assert "does not support API-key connect" in response.json()["detail"]

    def test_missing_api_key_header_rejected(self, client: TestClient, db: Session) -> None:
        user = UserFactory()

        response = client.post(f"/api/v1/users/{user.id}/connections/garmin", json={"api_key": TEST_API_KEY})

        assert response.status_code == 401

    def test_empty_api_key_is_validation_error(
        self,
        client: TestClient,
        db: Session,
        dummy_strategy: DummyApiKeyStrategy,
    ) -> None:
        user = UserFactory()

        response = client.post(
            f"/api/v1/users/{user.id}/connections/garmin",
            json={"api_key": ""},
            headers=_headers(),
        )

        assert response.status_code == 422
        assert dummy_strategy.connect_calls == []
