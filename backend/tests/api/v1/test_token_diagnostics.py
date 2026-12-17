import hashlib
import logging
from datetime import timedelta
from typing import cast
from unittest.mock import patch
from uuid import UUID

import pytest
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.models import RefreshToken
from app.schemas.auth import SDKTokenOrigin
from app.services import refresh_token_service
from app.utils.logging_setup import STRUCTURED
from tests.factories import ApplicationFactory, DeveloperFactory, UserFactory
from tests.utils import developer_auth_headers


@pytest.fixture
def token_logs(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> pytest.LogCaptureFixture:
    # App logs do not propagate to pytest's root handler.
    logger = logging.getLogger("app.services.refresh_token_service")
    monkeypatch.setattr(logger, "handlers", [caplog.handler])
    monkeypatch.setattr(logger, "propagate", False)
    caplog.set_level(logging.INFO, logger.name)
    return caplog


def _events(records: list[logging.LogRecord], action: str, level: int) -> list[dict[str, str | None]]:
    events = []
    for record in records:
        attributes = getattr(record, STRUCTURED, {}).get("attributes", {})
        if attributes.get("action") == action:
            assert record.levelno == level
            events.append(attributes)
    return events


@pytest.mark.parametrize("reason", ["not_found", "already_revoked", "developer_expired"])
def test_rejection_diagnostics(
    client: TestClient, db: Session, api_v1_prefix: str, token_logs: pytest.LogCaptureFixture, reason: str
) -> None:
    token_id = "rt-unknown-token-for-log-test"
    expected = {"reason": reason}
    if reason == "already_revoked":
        user = UserFactory()
        token_id = refresh_token_service.create_sdk_refresh_token(db, str(user.id), SDKTokenOrigin.ADMIN)
        refresh_token_service.revoke_token(db, token_id)
        expected.update(token_type="sdk", user_id=str(user.id))
    elif reason == "developer_expired":
        developer = DeveloperFactory()
        token_id = refresh_token_service.create_developer_refresh_token(db, cast(UUID, developer.id))
        token = db.get(RefreshToken, token_id)
        assert token is not None
        token.created_at -= timedelta(days=settings.developer_refresh_token_expire_days + 1)
        db.commit()
        expected.update(token_type="developer", developer_id=str(developer.id))

    with patch("app.utils.structured_logging._report") as report:
        response = client.post(f"{api_v1_prefix}/token/refresh", json={"refresh_token": token_id})
        report.assert_not_called()

    assert response.status_code == 401
    assert response.content == (
        b'{"title":"Unauthorized","status":401,"detail":"Invalid or revoked refresh token","code":"UNAUTHORIZED"}'
    )
    (event,) = _events(token_logs.records, "refresh_token_rejected", logging.WARNING)
    assert expected.items() <= event.items()
    if reason != "not_found":
        row = db.get(RefreshToken, token_id)
        assert row is not None
        assert event["revoked_at"] == (row.revoked_at.isoformat() if row.revoked_at else None)
        assert event["created_at"] == row.created_at.isoformat()
    assert all(token_id not in repr(vars(record)) for record in token_logs.records)


@pytest.mark.parametrize("matching_key", [True, False])
def test_sdk_retry_diagnostics(
    client: TestClient,
    db: Session,
    api_v1_prefix: str,
    token_logs: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    matching_key: bool,
) -> None:
    parent = refresh_token_service.create_sdk_refresh_token(db, str(UserFactory().id), SDKTokenOrigin.ADMIN)
    url = f"{api_v1_prefix}/token/refresh"
    body = {"refresh_token": parent}
    key = "rotation-key-0123456789abcdef"
    retry_key = key if matching_key else "different-key-0123456789abcdef"
    monkeypatch.setattr(logging.getLogger("app"), "handlers", [token_logs.handler])
    token_logs.set_level(logging.DEBUG, "app")
    token_logs.set_level(logging.DEBUG, "app.services.refresh_token_service")

    first = client.post(url, json=body, headers={"Idempotency-Key": key})
    assert first.status_code == 200
    child = first.json()["refresh_token"]
    retry = client.post(url, json=body, headers={"Idempotency-Key": retry_key})

    assert not _events(token_logs.records, "sdk_token_minted", logging.INFO)
    rejections = _events(token_logs.records, "refresh_token_rejected", logging.WARNING)
    sensitive = [parent, child, first.json()["access_token"]]
    if matching_key:
        assert retry.status_code == 200
        assert retry.json()["refresh_token"] == child
        sensitive.append(retry.json()["access_token"])
        assert not rejections
    else:
        assert retry.status_code == 401
        (event,) = rejections
        assert event["reason"] == "already_revoked"

    for value in (key, retry_key):
        sensitive.extend([value, hashlib.sha256(value.encode()).hexdigest()])
    for record in token_logs.records:
        assert all(value not in repr(vars(record)) for value in sensitive)


@pytest.mark.parametrize("origin", ["application", "admin", "invite"])
def test_sdk_mint_diagnostics(
    client: TestClient, db: Session, api_v1_prefix: str, token_logs: pytest.LogCaptureFixture, origin: str
) -> None:
    developer = DeveloperFactory()
    user = UserFactory()
    url = f"{api_v1_prefix}/users/{user.id}/token"
    headers = developer_auth_headers(str(developer.id))
    if origin == "application":
        app = ApplicationFactory(developer=developer, app_secret="test_app_secret")
        response = client.post(url, json={"app_id": app.app_id, "app_secret": "test_app_secret"})
    elif origin == "admin":
        response = client.post(url, headers=headers)
    else:
        invite = client.post(f"{api_v1_prefix}/users/{user.id}/invitation-code", headers=headers)
        response = client.post(f"{api_v1_prefix}/invitation-code/redeem", json={"code": invite.json()["code"]})

    assert response.status_code == 200
    data = response.json()
    rotated = client.post(f"{api_v1_prefix}/token/refresh", json={"refresh_token": data["refresh_token"]})
    assert rotated.status_code == 200
    (event,) = _events(token_logs.records, "sdk_token_minted", logging.INFO)
    assert event["origin"] == origin
    assert event["user_id"] == user.id
    for value in (data["access_token"], data["refresh_token"], "test_app_secret"):
        assert all(value not in repr(vars(record)) for record in token_logs.records)
