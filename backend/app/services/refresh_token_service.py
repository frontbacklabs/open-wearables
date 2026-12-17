import hashlib
import hmac
import re
import secrets
from datetime import datetime, timedelta, timezone
from uuid import UUID

from app.config import settings
from app.database import DbSession
from app.models import Application, RefreshToken
from app.repositories.refresh_token_repository import refresh_token_repository
from app.schemas.auth import SDKTokenOrigin, TokenResponse, TokenType
from app.utils.exceptions import AppError, AuthenticationError, NotFoundError
from app.utils.security import create_access_token
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


class RefreshTokenService:
    """Service for managing refresh tokens."""

    def __init__(self) -> None:
        self.repo = refresh_token_repository

    @staticmethod
    def _generate_refresh_token_id() -> str:
        """Generate an opaque refresh token ID with rt- prefix."""
        return f"rt-{secrets.token_hex(16)}"

    @staticmethod
    def _sdk_app_id_claim(
        origin: SDKTokenOrigin,
        application: Application | None,
        issued_by_developer_id: UUID | None,
    ) -> str:
        """Build the app_id claim of an SDK access token from where the token came from."""
        if origin == SDKTokenOrigin.APPLICATION:
            return application.app_id  # ty:ignore[missing-union-attribute]
        # The issuing developer may have been deleted since; keep the origin prefix alone then
        return f"{origin}:{issued_by_developer_id}" if issued_by_developer_id else str(origin)

    def _sdk_access_token(
        self,
        user_id: str,
        origin: SDKTokenOrigin,
        application: Application | None,
        issued_by_developer_id: UUID | None,
    ) -> str:
        return create_access_token(
            subject=str(user_id),
            scope="sdk",
            app_id=self._sdk_app_id_claim(origin, application, issued_by_developer_id),
        )

    def issue_sdk_tokens(
        self,
        db_session: DbSession,
        user_id: str,
        origin: SDKTokenOrigin,
        application: Application | None = None,
        issued_by_developer_id: UUID | None = None,
    ) -> tuple[str, str]:
        """Issue an SDK access token and a matching refresh token.

        Args:
            db_session: Database session
            user_id: The OpenWearables User ID
            origin: How the token is being issued
            application: The application that requested the token (APPLICATION origin)
            issued_by_developer_id: The developer who issued the token (ADMIN / INVITE origin)

        Returns:
            Tuple of (access_token, refresh_token)
        """
        access_token = self._sdk_access_token(user_id, origin, application, issued_by_developer_id)
        refresh_token = self.create_sdk_refresh_token(
            db_session,
            user_id=user_id,
            origin=origin,
            application_id=application.id if application else None,
            issued_by_developer_id=issued_by_developer_id,
        )
        logger.info("Minted SDK token", action="sdk_token_minted", user_id=user_id, origin=str(origin))
        return access_token, refresh_token

    def create_sdk_refresh_token(
        self,
        db_session: DbSession,
        user_id: str,
        origin: SDKTokenOrigin,
        application_id: UUID | None = None,
        issued_by_developer_id: UUID | None = None,
        *,
        parent: RefreshToken | None = None,
    ) -> str:
        """Create a refresh token for an SDK token.

        Args:
            db_session: Database session
            user_id: The OpenWearables User ID
            origin: How the token was issued
            application_id: The application that requested the token (APPLICATION origin)
            issued_by_developer_id: The developer who issued the token (ADMIN / INVITE origin)

        Returns:
            The refresh token string (rt-{hex})
        """
        token_id = self._generate_refresh_token_id()
        token = RefreshToken(
            id=token_id,
            token_type=TokenType.SDK,
            user_id=user_id,
            origin=origin,
            application_id=application_id,
            issued_by_developer_id=issued_by_developer_id,
            developer_id=None,
            created_at=datetime.now(timezone.utc),
            last_used_at=None,
            revoked_at=None,
        )
        if parent is not None:
            parent.rotated_to_id = token_id
        self.repo.create(db_session, token)
        logger.debug(
            "Created SDK refresh token",
            action="sdk_refresh_token_created",
            user_id=str(user_id),
            origin=str(origin),
        )
        return token_id

    def create_developer_refresh_token(self, db_session: DbSession, developer_id: UUID) -> str:
        """Create a refresh token for a developer token.

        Args:
            db_session: Database session
            developer_id: The developer ID

        Returns:
            The refresh token string (rt-{hex})
        """
        token_id = self._generate_refresh_token_id()
        token = RefreshToken(
            id=token_id,
            token_type=TokenType.DEVELOPER,
            user_id=None,
            developer_id=developer_id,
            created_at=datetime.now(timezone.utc),
            last_used_at=None,
            revoked_at=None,
        )
        self.repo.create(db_session, token)
        logger.debug("Created developer refresh token", developer_id=str(developer_id))
        return token_id

    @staticmethod
    def _log_rejection(token: RefreshToken | None) -> None:
        fields: dict[str, str | None] = {}
        reason = "not_found"
        if token is not None:
            # Only developer tokens can fail the claim without a revocation.
            reason = "already_revoked" if token.revoked_at else "developer_expired"
            fields["token_type"] = str(token.token_type)
            fields["created_at"] = token.created_at.isoformat()
            fields["revoked_at"] = token.revoked_at.isoformat() if token.revoked_at else None
            if token.token_type == TokenType.SDK:
                fields["user_id"] = token.user_id
            else:
                fields["developer_id"] = str(token.developer_id)
        logger.warning("Refresh token rejected", action="refresh_token_rejected", reason=reason, **fields)

    def _retry_child(
        self, db_session: DbSession, parent: RefreshToken | None, rotation_key_hash: str | None
    ) -> RefreshToken | None:
        grace = settings.sdk_refresh_token_reuse_grace_seconds
        if grace <= 0 or rotation_key_hash is None:
            return None

        if (
            parent is None
            or parent.token_type != TokenType.SDK
            or parent.revoked_at is None
            or datetime.now(timezone.utc) - parent.revoked_at > timedelta(seconds=grace)
            or parent.rotated_to_id is None
            or parent.rotation_key_hash is None
            or not hmac.compare_digest(rotation_key_hash, parent.rotation_key_hash)
        ):
            return None

        child = self.repo.get_by_id(db_session, parent.rotated_to_id)
        if (
            child is None
            or child.token_type != TokenType.SDK
            or child.user_id != parent.user_id
            or child.revoked_at is not None
        ):
            return None
        return child

    def refresh_token(
        self, db_session: DbSession, refresh_token_str: str, idempotency_key: str | None = None
    ) -> TokenResponse:
        """Exchange a refresh token for a new access token.

        Implements refresh token rotation: the old refresh token is revoked and
        a new one is issued. A proven SDK retry recovers the direct child.

        Args:
            db_session: Database session
            refresh_token_str: The refresh token string
            idempotency_key: Optional SDK secret for this rotation

        Returns:
            TokenResponse with new access token and new refresh token

        Raises:
            AuthenticationError: If the refresh token is invalid or revoked
        """
        developer_max_age = timedelta(days=settings.developer_refresh_token_expire_days)
        token = self.repo.claim_valid_token(
            db_session,
            refresh_token_str,
            developer_max_age=developer_max_age,
        )
        rotation_key_hash = None
        if idempotency_key and re.fullmatch(r"[A-Za-z0-9_-]{22,128}", idempotency_key):
            rotation_key_hash = hashlib.sha256(idempotency_key.encode()).hexdigest()

        retry = token is None
        if token is None:
            parent = self.repo.get_by_id(db_session, refresh_token_str)
            token = self._retry_child(db_session, parent, rotation_key_hash)
            if token is None:
                self._log_rejection(parent)
                raise AuthenticationError("Invalid or revoked refresh token")

        if token.token_type == TokenType.SDK:
            if token.user_id is None or token.origin is None:
                raise AuthenticationError("Invalid or revoked refresh token")
            access_token = self._sdk_access_token(
                token.user_id, token.origin, token.application, token.issued_by_developer_id
            )
            if retry:
                new_refresh_token = token.id
            else:
                # create commits the claim, parent metadata and child together.
                token.rotation_key_hash = rotation_key_hash
                new_refresh_token = self.create_sdk_refresh_token(
                    db_session,
                    user_id=token.user_id,
                    origin=token.origin,
                    application_id=token.application_id,
                    issued_by_developer_id=token.issued_by_developer_id,
                    parent=token,
                )
                logger.debug("Refreshed SDK token (rotated)", user_id=str(token.user_id))
        elif token.token_type == TokenType.DEVELOPER:
            access_token = create_access_token(subject=str(token.developer_id))
            new_refresh_token = self.create_developer_refresh_token(
                db_session,
                developer_id=token.developer_id,  # ty:ignore[invalid-argument-type]
            )
            logger.debug("Refreshed developer token (rotated)", developer_id=str(token.developer_id))
        else:
            raise AppError(f"Unknown token type: {token.token_type}")  # a stored state we never write: 500

        return TokenResponse(
            access_token=access_token,
            token_type="bearer",
            refresh_token=new_refresh_token,
            expires_in=settings.access_token_expire_minutes * 60,
        )

    def revoke_token(self, db_session: DbSession, refresh_token_str: str) -> bool:
        """Revoke a refresh token.

        Args:
            db_session: Database session
            refresh_token_str: The refresh token string

        Returns:
            True if the token was revoked, False if not found

        Raises:
            NotFoundError: If the refresh token is not found
        """
        token = self.repo.claim_valid_token(db_session, refresh_token_str)
        if not token:
            raise NotFoundError("Refresh token not found")

        db_session.commit()
        logger.debug(
            "Revoked refresh token",
            token_type=str(token.token_type),
            user_id=str(token.user_id) if token.user_id else None,
            developer_id=str(token.developer_id) if token.developer_id else None,
        )
        return True


refresh_token_service = RefreshTokenService()
