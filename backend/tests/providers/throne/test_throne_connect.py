from datetime import datetime

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from pydantic import SecretStr
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.config import settings
from app.models import UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.model_crud.data_priority import ProviderSettingUpdate
from app.services.provider_settings_service import provider_settings_service
from app.services.providers.base_strategy import InvalidApiKeyError, ProviderUnavailableError
from app.services.providers.throne.api_key import decrypt_token, encrypt_token
from app.services.providers.throne.strategy import ProviderAccountMismatchError, ThroneStrategy
from app.utils.exceptions import ConfigurationError, ConflictError
from tests.factories import ApiKeyFactory, DataSourceFactory, UserConnectionFactory, UserFactory
from tests.providers.throne.conftest import TEST_KEY, TEST_TOKEN, wire_strategy
from tests.utils import api_key_headers


def me_response(status: int = 200) -> httpx.Response:
    return httpx.Response(
        status,
        json={"id": "throne-user-1", "firstName": "Never", "lastName": "Stored", "created": "2026-01-01T00:00:00"},
    )


def test_format_check_happens_before_network(strategy: ThroneStrategy) -> None:
    requests = []
    wire_strategy(strategy, lambda request: me_response(), requests)
    with pytest.raises(InvalidApiKeyError):
        strategy.connect_with_api_key(None, "user", "not-a-throne-token")  # type: ignore[arg-type]
    assert requests == []


def test_connect_success_encrypts_token_and_stores_no_names(
    client: TestClient, db: Session, strategy: ThroneStrategy, mocker: MockerFixture
) -> None:
    requests = []
    wire_strategy(strategy, lambda request: me_response(), requests)
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    delay = mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")
    user = UserFactory()

    response = client.post(
        f"/api/v1/users/{user.id}/connections/throne",
        json={"api_key": TEST_TOKEN},
        headers=api_key_headers(ApiKeyFactory().plain_key),
    )

    assert response.status_code == 201, response.text
    assert TEST_TOKEN not in response.text
    connection = db.query(UserConnection).filter_by(user_id=user.id, provider="throne").one()
    assert connection.provider_user_id == "throne-user-1"
    assert connection.provider_username is None
    assert connection.access_token != TEST_TOKEN
    assert TEST_TOKEN not in connection.access_token
    assert decrypt_token(connection.access_token) == TEST_TOKEN
    assert connection.refresh_token is None
    assert connection.status == ConnectionStatus.ACTIVE
    start = delay.call_args.kwargs["start_date"]
    assert (
        abs((datetime.fromisoformat(delay.call_args.kwargs["end_date"]) - datetime.fromisoformat(start)).days - 365)
        <= 1
    )


@pytest.mark.parametrize("status", [401, 429, 500])
def test_rejected_or_unavailable_token_stores_nothing(db: Session, strategy: ThroneStrategy, status: int) -> None:
    headers = {"Retry-After": "17"} if status == 429 else {}
    wire_strategy(strategy, lambda request: httpx.Response(status, json={"code": "ERROR"}, headers=headers), [])
    error = InvalidApiKeyError if status == 401 else ProviderUnavailableError
    with pytest.raises(error) as caught:
        strategy.connect_with_api_key(db, "user", TEST_TOKEN)
    if status == 429:
        assert "17" in str(caught.value)
    assert TEST_TOKEN not in str(caught.value)
    assert db.query(UserConnection).filter_by(provider="throne").count() == 0


def test_same_throne_account_on_another_user_conflicts(db: Session, strategy: ThroneStrategy) -> None:
    wire_strategy(strategy, lambda request: me_response(), [])
    first = strategy.connect_with_api_key(db, UserFactory().id, TEST_TOKEN)
    assert first.user_id != "other-user"
    with pytest.raises(ConflictError):
        strategy.connect_with_api_key(db, UserFactory().id, TEST_TOKEN)


def test_same_user_post_rotates_and_reactivates(db: Session, strategy: ThroneStrategy) -> None:
    wire_strategy(strategy, lambda request: me_response(), [])
    user = UserFactory()
    first = strategy.connect_with_api_key(db, user.id, TEST_TOKEN)
    first.status = ConnectionStatus.REVOKED
    db.commit()
    rotated = TEST_TOKEN + "_rotated"
    second = strategy.connect_with_api_key(db, user.id, rotated)
    assert second.id == first.id
    assert second.status == ConnectionStatus.ACTIVE
    assert decrypt_token(second.access_token) == rotated


@pytest.mark.parametrize("key", [None, SecretStr(""), SecretStr("malformed")])
def test_disabled_key_states_raise_configuration_error(
    monkeypatch: pytest.MonkeyPatch, db: Session, strategy: ThroneStrategy, key: SecretStr | None
) -> None:
    monkeypatch.setattr(settings, "throne_token_encryption_key", key)
    requests = []
    wire_strategy(strategy, lambda request: me_response(), requests)
    with pytest.raises(ConfigurationError):
        strategy.connect_with_api_key(db, "user", TEST_TOKEN)
    assert requests == []


def test_valid_key_round_trip() -> None:
    ciphertext = Fernet(TEST_KEY.encode()).encrypt(TEST_TOKEN.encode()).decode()
    assert decrypt_token(ciphertext) == TEST_TOKEN


def test_admin_disabled_provider_rejects_before_network(
    client: TestClient, db: Session, strategy: ThroneStrategy, mocker: MockerFixture
) -> None:
    provider_settings_service.update_provider_setting(db, "throne", ProviderSettingUpdate(is_enabled=False))
    requests = []
    wire_strategy(strategy, lambda request: me_response(), requests)
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    user = UserFactory()

    response = client.post(
        f"/api/v1/users/{user.id}/connections/throne",
        json={"api_key": TEST_TOKEN},
        headers=api_key_headers(ApiKeyFactory().plain_key),
    )

    assert response.status_code == 400
    assert requests == []


def test_different_throne_account_requires_disconnect(db: Session, strategy: ThroneStrategy) -> None:
    wire_strategy(strategy, lambda request: me_response(), [])
    user = UserFactory()
    strategy.connect_with_api_key(db, user.id, TEST_TOKEN)
    retained = DataSourceFactory(user=user, provider="throne")
    other_account = httpx.Response(
        200, json={"id": "throne-user-2", "firstName": "Never", "lastName": "Stored", "created": "2026-01-01T00:00:00"}
    )
    wire_strategy(strategy, lambda request: other_account, [])

    with pytest.raises(ProviderAccountMismatchError, match="different Throne account"):
        strategy.connect_with_api_key(db, user.id, TEST_TOKEN + "_other")

    existing = db.query(UserConnection).filter_by(user_id=user.id, provider="throne").one()
    existing.status = ConnectionStatus.REVOKED
    db.delete(retained)
    db.commit()
    switched = strategy.connect_with_api_key(db, user.id, TEST_TOKEN + "_other")
    assert switched.provider_user_id == "throne-user-2"


@pytest.mark.parametrize("status", [ConnectionStatus.ACTIVE, ConnectionStatus.REVOKED])
def test_connect_different_account_with_retained_data_has_own_code(
    client: TestClient, db: Session, strategy: ThroneStrategy, mocker: MockerFixture, status: ConnectionStatus
) -> None:
    wire_strategy(strategy, lambda request: me_response(), [])
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    delay = mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")
    user = UserFactory()
    stored_token = encrypt_token(TEST_TOKEN)
    connection = UserConnectionFactory(
        user=user, provider="throne", provider_user_id="throne-user-2", access_token=stored_token, status=status
    )
    DataSourceFactory(user=user, provider="throne")
    pasted_token = TEST_TOKEN + "_other"

    response = client.post(
        f"/api/v1/users/{user.id}/connections/throne",
        json={"api_key": pasted_token},
        headers=api_key_headers(ApiKeyFactory().plain_key),
    )

    # Bare booleans, so a failure never prints a token.
    token_leaked = pasted_token in response.text
    assert not token_leaked
    assert response.status_code == 409
    assert response.json()["code"] == "PROVIDER_ACCOUNT_MISMATCH"
    db.refresh(connection)
    token_unchanged = connection.access_token == stored_token
    assert token_unchanged
    assert connection.provider_user_id == "throne-user-2"
    assert connection.status == status
    delay.assert_not_called()


def test_connect_account_active_on_another_user_keeps_conflict_code(
    client: TestClient, db: Session, strategy: ThroneStrategy, mocker: MockerFixture
) -> None:
    wire_strategy(strategy, lambda request: me_response(), [])
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    delay = mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")
    UserConnectionFactory(user=UserFactory(), provider="throne", provider_user_id="throne-user-1")
    user = UserFactory()

    response = client.post(
        f"/api/v1/users/{user.id}/connections/throne",
        json={"api_key": TEST_TOKEN},
        headers=api_key_headers(ApiKeyFactory().plain_key),
    )

    token_leaked = TEST_TOKEN in response.text
    assert not token_leaked
    assert response.status_code == 409
    assert response.json()["code"] == "CONFLICT"
    assert db.query(UserConnection).filter_by(user_id=user.id, provider="throne").count() == 0
    delay.assert_not_called()


def test_malformed_profile_response_does_not_chain_names(db: Session, strategy: ThroneStrategy) -> None:
    wire_strategy(
        strategy,
        lambda request: httpx.Response(200, json={"firstName": "SentinelFirst", "lastName": "SentinelLast"}),
        [],
    )

    with pytest.raises(ProviderUnavailableError) as caught:
        strategy.connect_with_api_key(db, "user", TEST_TOKEN)

    assert caught.value.__suppress_context__ is True
    assert "SentinelFirst" not in str(caught.value)
    assert "SentinelLast" not in str(caught.value)
