"""
Tests for token refresh endpoints.

Tests cover:
- POST /api/v1/token/refresh - exchange refresh token for new access token
- DELETE /api/v1/token/refresh - revoke refresh token
"""

import hashlib
import logging
from datetime import timedelta

import pytest
from jose import jwt
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import Settings, settings
from app.models import RefreshToken
from app.schemas.auth import SDKTokenOrigin
from app.services import refresh_token_service
from tests.factories import ApplicationFactory, DeveloperFactory, UserFactory
from tests.utils import developer_auth_headers


class TestRefreshToken:
    """Tests for POST /api/v1/token/refresh."""

    def test_refresh_sdk_token_success(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Valid SDK refresh token should return new access token and rotated refresh token."""
        # Arrange
        user = UserFactory()
        application = ApplicationFactory(developer=DeveloperFactory())
        refresh_token = refresh_token_service.create_sdk_refresh_token(
            db, user.id, SDKTokenOrigin.APPLICATION, application_id=application.id
        )

        # Act
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": refresh_token},
        )

        # Assert
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert data["token_type"] == "bearer"
        assert data["expires_in"] == settings.access_token_expire_minutes * 60
        # Refresh token should be rotated (new token returned)
        assert data["refresh_token"] != refresh_token
        assert data["refresh_token"].startswith("rt-")

        # Verify the access token contains correct claims
        payload = jwt.decode(
            data["access_token"], settings.secret_key, algorithms=[settings.algorithm], options={"verify_exp": False}
        )
        assert payload["sub"] == str(user.id)
        assert payload["scope"] == "sdk"
        assert payload["app_id"] == application.app_id

    @pytest.mark.parametrize("origin", [SDKTokenOrigin.ADMIN, SDKTokenOrigin.INVITE])
    def test_refresh_developer_issued_sdk_token_keeps_app_id_claim(
        self, client: TestClient, db: Session, api_v1_prefix: str, origin: SDKTokenOrigin
    ) -> None:
        """Refreshing an admin/invite SDK token should keep the "{origin}:{developer_id}" app_id claim."""
        # Arrange
        user = UserFactory()
        developer = DeveloperFactory()
        refresh_token = refresh_token_service.create_sdk_refresh_token(
            db, user.id, origin, issued_by_developer_id=developer.id
        )

        # Act
        response = client.post(f"{api_v1_prefix}/token/refresh", json={"refresh_token": refresh_token})

        # Assert
        assert response.status_code == 200
        payload = jwt.decode(
            response.json()["access_token"],
            settings.secret_key,
            algorithms=[settings.algorithm],
            options={"verify_exp": False},
        )
        assert payload["app_id"] == f"{origin}:{developer.id}"
        rotated = db.get(RefreshToken, response.json()["refresh_token"])
        assert rotated.origin == origin
        assert rotated.issued_by_developer_id == developer.id

    def test_refresh_sdk_token_of_deleted_application_fails(
        self, client: TestClient, db: Session, api_v1_prefix: str
    ) -> None:
        """Deleting an application should cut off the refresh tokens it issued."""
        # Arrange
        developer = DeveloperFactory()
        application = ApplicationFactory(developer=developer)
        refresh_token = refresh_token_service.create_sdk_refresh_token(
            db, UserFactory().id, SDKTokenOrigin.APPLICATION, application_id=application.id
        )
        delete_response = client.delete(
            f"{api_v1_prefix}/applications/{application.app_id}",
            headers=developer_auth_headers(developer.id),
        )
        assert delete_response.status_code == 204

        # Act
        response = client.post(f"{api_v1_prefix}/token/refresh", json={"refresh_token": refresh_token})

        # Assert
        assert response.status_code == 401

    def test_refresh_developer_token_success(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Valid developer refresh token should return new access token and rotated refresh token."""
        # Arrange
        developer = DeveloperFactory()
        refresh_token = refresh_token_service.create_developer_refresh_token(db, developer.id)

        # Act
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": refresh_token},
        )

        # Assert
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert data["token_type"] == "bearer"
        assert data["expires_in"] == settings.access_token_expire_minutes * 60
        # Refresh token should be rotated (new token returned)
        assert data["refresh_token"] != refresh_token
        assert data["refresh_token"].startswith("rt-")

        # Verify the access token contains developer ID
        payload = jwt.decode(
            data["access_token"], settings.secret_key, algorithms=[settings.algorithm], options={"verify_exp": False}
        )
        assert payload["sub"] == str(developer.id)
        # Developer tokens don't have scope or app_id
        assert "scope" not in payload or payload.get("scope") is None

    def test_refresh_invalid_token(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Invalid refresh token should return 401."""
        # Act
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": "rt-invalidtoken12345678901234567890"},
        )

        # Assert
        assert response.status_code == 401
        assert response.json()["detail"] == "Invalid or revoked refresh token"

    def test_refresh_revoked_token(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Revoked refresh token should return 401."""
        # Arrange
        user = UserFactory()
        refresh_token = refresh_token_service.create_sdk_refresh_token(db, user.id, SDKTokenOrigin.ADMIN)
        refresh_token_service.revoke_token(db, refresh_token)

        # Act
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": refresh_token},
        )

        # Assert
        assert response.status_code == 401
        assert response.json()["detail"] == "Invalid or revoked refresh token"

    def test_refresh_token_missing_body(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Missing refresh_token in body should return validation error."""
        # Act
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={},
        )

        # Assert
        assert response.status_code in [400, 422]

    def test_refresh_token_rotation_invalidates_old_token(
        self, client: TestClient, db: Session, api_v1_prefix: str
    ) -> None:
        """Old refresh token should be invalid after rotation."""
        # Arrange
        user = UserFactory()
        old_refresh_token = refresh_token_service.create_sdk_refresh_token(db, user.id, SDKTokenOrigin.ADMIN)

        # Act - refresh once to rotate
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": old_refresh_token},
        )
        assert response.status_code == 200
        new_refresh_token = response.json()["refresh_token"]

        # Assert - old token should be invalid
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": old_refresh_token},
        )
        assert response.status_code == 401

        # Assert - new token should work
        response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": new_refresh_token},
        )
        assert response.status_code == 200


class TestRevokeRefreshToken:
    """Tests for POST /api/v1/token/revoke."""

    def test_revoke_token_success(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Valid refresh token should be revoked successfully."""
        # Arrange
        user = UserFactory()
        refresh_token = refresh_token_service.create_sdk_refresh_token(db, user.id, SDKTokenOrigin.ADMIN)

        # Act
        response = client.post(
            f"{api_v1_prefix}/token/revoke",
            json={"refresh_token": refresh_token},
        )

        # Assert
        assert response.status_code == 204

        # Verify token is now revoked by trying to refresh
        refresh_response = client.post(
            f"{api_v1_prefix}/token/refresh",
            json={"refresh_token": refresh_token},
        )
        assert refresh_response.status_code == 401

    def test_revoke_token_not_found(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Non-existent refresh token should return 404."""
        # Act
        response = client.post(
            f"{api_v1_prefix}/token/revoke",
            json={"refresh_token": "rt-nonexistent123456789012345678"},
        )

        # Assert
        assert response.status_code == 404

    def test_revoke_already_revoked_token(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Already revoked token should return 404."""
        # Arrange
        user = UserFactory()
        refresh_token = refresh_token_service.create_sdk_refresh_token(db, user.id, SDKTokenOrigin.ADMIN)
        refresh_token_service.revoke_token(db, refresh_token)

        # Act
        response = client.post(
            f"{api_v1_prefix}/token/revoke",
            json={"refresh_token": refresh_token},
        )

        # Assert
        assert response.status_code == 404


class TestLoginReturnsRefreshToken:
    """Tests that login endpoint returns refresh token."""

    def test_login_returns_refresh_token(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Login should return both access_token and refresh_token."""
        # Arrange
        DeveloperFactory(email="test@example.com", password="test123")

        # Act
        response = client.post(
            f"{api_v1_prefix}/auth/login",
            data={"username": "test@example.com", "password": "test123"},
        )

        # Assert
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert "refresh_token" in data
        assert data["token_type"] == "bearer"
        assert data["expires_in"] == settings.access_token_expire_minutes * 60
        assert data["refresh_token"].startswith("rt-")


class TestSDKTokenReturnsRefreshToken:
    """Tests that SDK token endpoint returns refresh token (for app credentials)."""

    def test_sdk_token_returns_refresh_token_for_app_credentials(
        self, client: TestClient, db: Session, api_v1_prefix: str
    ) -> None:
        """SDK token with app credentials should return refresh token."""
        # Arrange
        developer = DeveloperFactory()
        application = ApplicationFactory(developer=developer, app_secret="test_app_secret")
        user = UserFactory()  # Create actual user for FK constraint

        # Act
        response = client.post(
            f"{api_v1_prefix}/users/{user.id}/token",
            json={"app_id": application.app_id, "app_secret": "test_app_secret"},
        )

        # Assert
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert "refresh_token" in data
        assert data["token_type"] == "bearer"
        assert data["expires_in"] == settings.access_token_expire_minutes * 60
        assert data["refresh_token"].startswith("rt-")

    def test_admin_sdk_token_returns_refresh_token(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        """Admin-generated SDK token should return refresh token."""
        # Arrange
        developer = DeveloperFactory()
        user = UserFactory()  # Create user
        headers = developer_auth_headers(developer.id)

        # Act
        response = client.post(
            f"{api_v1_prefix}/users/{user.id}/token",
            headers=headers,
        )

        # Assert
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert "refresh_token" in data
        assert data["refresh_token"].startswith("rt-")
        assert data["token_type"] == "bearer"
        assert data["expires_in"] == settings.access_token_expire_minutes * 60


class TestSDKRefreshRetry:
    key = "Retry_Secret-0123456789"
    headers = {"Idempotency-Key": key}

    def test_default_reuse_grace_seconds(self) -> None:
        assert Settings.model_fields["sdk_refresh_token_reuse_grace_seconds"].default == 21600

    def test_six_hour_retry_window(self, client: TestClient, db: Session, api_v1_prefix: str) -> None:
        parent_id = refresh_token_service.create_sdk_refresh_token(db, UserFactory.create().id, SDKTokenOrigin.ADMIN)
        url = f"{api_v1_prefix}/token/refresh"
        body = {"refresh_token": parent_id}
        first = client.post(url, json=body, headers=self.headers)
        assert first.status_code == 200
        parent = db.get(RefreshToken, parent_id)
        assert parent is not None
        assert parent.revoked_at is not None
        rotated_at = parent.revoked_at

        parent.revoked_at = rotated_at - timedelta(hours=5, minutes=59)
        db.commit()
        retry = client.post(url, json=body, headers=self.headers)
        assert retry.status_code == 200
        assert retry.json()["refresh_token"] == first.json()["refresh_token"]

        parent.revoked_at = rotated_at - timedelta(hours=6, seconds=1)
        db.commit()
        expired = client.post(url, json=body, headers=self.headers)
        assert expired.status_code == 401
        assert expired.content == (
            b'{"title":"Unauthorized","status":401,"detail":"Invalid or revoked refresh token","code":"UNAUTHORIZED"}'
        )

    def test_recover_lost_response(
        self, client: TestClient, db: Session, api_v1_prefix: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        user = UserFactory.create()
        application = ApplicationFactory.create(developer=DeveloperFactory.create())
        parent_id = refresh_token_service.create_sdk_refresh_token(
            db, user.id, SDKTokenOrigin.APPLICATION, application_id=application.id
        )
        url = f"{api_v1_prefix}/token/refresh"
        body = {"refresh_token": parent_id}
        app_logger = logging.getLogger("app")
        app_logger.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.DEBUG, logger="app"):
                first = client.post(url, json=body, headers=self.headers)
                assert first.status_code == 200
                child_id = first.json()["refresh_token"]
                for _ in range(2):
                    retry = client.post(url, json=body, headers=self.headers)
                    assert retry.status_code == 200
                    assert retry.json()["refresh_token"] == child_id
                    claims = jwt.decode(
                        retry.json()["access_token"], settings.secret_key, algorithms=[settings.algorithm]
                    )
                    assert claims["sub"] == user.id
                    assert claims["scope"] == "sdk"
                    assert claims["app_id"] == application.app_id

                rotated = client.post(url, json={"refresh_token": child_id})
                assert rotated.status_code == 200
                assert rotated.json()["refresh_token"] != child_id
                assert client.post(url, json=body, headers=self.headers).status_code == 401
        finally:
            app_logger.removeHandler(caplog.handler)

        assert any("Refreshed SDK token" in record.getMessage() for record in caplog.records)
        digest = hashlib.sha256(self.key.encode()).hexdigest()
        for record in caplog.records:
            assert self.key not in repr(vars(record))
            assert digest not in repr(vars(record))

    @pytest.mark.parametrize(
        ("original", "retry"),
        [(key, None), (key, "b" * 22), (key, "bad"), (None, key), ("bad", "bad"), ("a" * 129, "a" * 129)],
    )
    def test_requires_matching_proof(
        self, client: TestClient, db: Session, api_v1_prefix: str, original: str | None, retry: str | None
    ) -> None:
        parent_id = refresh_token_service.create_sdk_refresh_token(db, UserFactory.create().id, SDKTokenOrigin.ADMIN)
        body = {"refresh_token": parent_id}
        url = f"{api_v1_prefix}/token/refresh"
        first = client.post(url, json=body, headers={"Idempotency-Key": original} if original else {})
        assert first.status_code == 200
        response = client.post(url, json=body, headers={"Idempotency-Key": retry} if retry else {})
        assert response.status_code == 401
        assert response.json()["detail"] == "Invalid or revoked refresh token"

    @pytest.mark.parametrize(
        "case", ["expired", "disabled", "revoke_parent", "revoke_child", "revoke_all", "developer", "unknown"]
    )
    def test_retry_denied(
        self, client: TestClient, db: Session, api_v1_prefix: str, monkeypatch: pytest.MonkeyPatch, case: str
    ) -> None:
        url = f"{api_v1_prefix}/token/refresh"
        user = UserFactory.create()
        if case == "developer":
            token_id = refresh_token_service.create_developer_refresh_token(db, DeveloperFactory.create().id)
        elif case == "unknown":
            token_id = "rt-" + "0" * 32
        else:
            token_id = refresh_token_service.create_sdk_refresh_token(db, user.id, SDKTokenOrigin.ADMIN)
        body = {"refresh_token": token_id}

        if case == "revoke_parent":
            assert client.post(f"{api_v1_prefix}/token/revoke", json=body).status_code == 204
        elif case != "unknown":
            first = client.post(url, json=body, headers=self.headers)
            assert first.status_code == 200
            parent = db.get(RefreshToken, token_id)
            assert parent is not None
            assert parent.revoked_at is not None
            if case == "expired":
                monkeypatch.setattr(settings, "sdk_refresh_token_reuse_grace_seconds", 120)
                parent.revoked_at -= timedelta(seconds=121)
                db.commit()
            elif case == "disabled":
                monkeypatch.setattr(settings, "sdk_refresh_token_reuse_grace_seconds", 0)
            elif case == "revoke_child":
                child = {"refresh_token": first.json()["refresh_token"]}
                assert client.post(f"{api_v1_prefix}/token/revoke", json=child).status_code == 204
            elif case == "revoke_all":
                assert refresh_token_service.repo.revoke_all_for_user(db, user.id) == 1
            elif case == "developer":
                assert parent.rotated_to_id is None
                assert parent.rotation_key_hash is None

        response = client.post(url, json=body, headers=self.headers)
        assert response.status_code == 401
        assert response.json()["detail"] == "Invalid or revoked refresh token"
