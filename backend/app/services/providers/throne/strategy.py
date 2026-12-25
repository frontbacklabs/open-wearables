"""Throne provider strategy (fork-only, personal API-key connect)."""

from datetime import datetime, timedelta, timezone
from math import ceil

from sqlalchemy import text

from app.config import settings
from app.database import DbSession
from app.models import DataSource, UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.schemas.model_crud.user_management import UserConnectionCreate
from app.schemas.providers.throne import Profile
from app.services.providers.base_strategy import (
    BaseProviderStrategy,
    InvalidApiKeyError,
    ProviderCapabilities,
    ProviderCoverage,
    ProviderRateLimitedError,
    ProviderUnavailableError,
)
from app.services.providers.throne.api_key import encrypt_token
from app.services.providers.throne.client import (
    ThroneClient,
    ThroneInvalidArgumentError,
    ThroneRateLimitedError,
    ThroneUnauthorizedError,
    ThroneUnavailableError,
)
from app.services.providers.throne.coverage import SLEEP_FIELDS, TIMESERIES, WORKOUT_FIELDS
from app.services.providers.throne.data_247 import Throne247Data
from app.utils.exceptions import ConflictError
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

_TOKEN_PREFIX = "thr_pat_live_"
_MAX_TOKEN_LENGTH = 512


class ProviderAccountMismatchError(ConflictError):
    """The user still has data from a different account of this provider."""

    code = "PROVIDER_ACCOUNT_MISMATCH"


class ThroneStrategy(BaseProviderStrategy):
    def __init__(self) -> None:
        super().__init__()
        self.client = ThroneClient(
            base_url=settings.throne_api_base_url,
            requests_per_minute=settings.throne_requests_per_minute,
        )
        self.data_247 = Throne247Data(
            provider_name=self.name,
            api_base_url=self.api_base_url,
            client=self.client,
        )

    @property
    def name(self) -> str:
        return ProviderName.THRONE.value

    @property
    def display_name(self) -> str:
        return "Throne"

    @property
    def api_base_url(self) -> str:
        return settings.throne_api_base_url

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(rest_pull=True, api_key_connect=True, max_historical_days=365)

    @property
    def coverage(self) -> ProviderCoverage:
        return ProviderCoverage(timeseries=TIMESERIES, workout_fields=WORKOUT_FIELDS, sleep_fields=SLEEP_FIELDS)

    @staticmethod
    def _valid_format(api_key: str) -> bool:
        return (
            api_key.startswith(_TOKEN_PREFIX)
            and len(api_key) <= _MAX_TOKEN_LENGTH
            and not any(character.isspace() for character in api_key)
        )

    def connect_with_api_key(self, db: DbSession, user_id: str, api_key: str) -> UserConnection:
        """Validate, encrypt and store a Throne personal access token."""
        if not self._valid_format(api_key):
            raise InvalidApiKeyError("Throne API key format is invalid")
        ciphertext = encrypt_token(api_key)

        try:
            profile = Profile.model_validate(self.client.get_me(api_key))
        except ThroneUnauthorizedError:
            raise InvalidApiKeyError("Throne rejected the API key") from None
        except ThroneRateLimitedError as e:
            detail = "Throne is temporarily rate limited"
            if e.retry_after is not None:
                detail += f"; retry after {max(1, ceil(e.retry_after))} seconds"
            raise ProviderRateLimitedError(detail, e.retry_after) from None
        except (ThroneInvalidArgumentError, ThroneUnavailableError, ValueError):
            raise ProviderUnavailableError("Throne could not validate the API key right now") from None

        # Serialize concurrent connects of the same Throne account so the duplicate check
        # below cannot both pass before either transaction commits.
        db.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": f"throne-connect:{profile.id}"}
        )
        duplicate = (
            db.query(UserConnection)
            .filter(
                UserConnection.provider == self.name,
                UserConnection.provider_user_id == profile.id,
                UserConnection.user_id != user_id,
                UserConnection.status == ConnectionStatus.ACTIVE,
            )
            .first()
        )
        if duplicate is not None:
            raise ConflictError("Throne account is already connected to another user")

        now = datetime.now(timezone.utc)
        # Throne says a personal token lasts one year but exposes no expiry timestamp;
        # this upper-bound estimate is informational only and is never refreshed.
        expires_at = now + timedelta(days=365)
        # Row-lock the current connection through the update. An in-flight sync makes the
        # same lock before writing, so account rotation cannot race it into resurrecting data.
        existing = (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user_id, UserConnection.provider == self.name)
            .with_for_update()
            .one_or_none()
        )
        if existing is None:
            created = self.connection_repo.create(
                db,
                UserConnectionCreate(
                    user_id=user_id,
                    provider=self.name,
                    provider_user_id=profile.id,
                    access_token=ciphertext,
                    refresh_token=None,
                    token_expires_at=expires_at,
                    status=ConnectionStatus.ACTIVE,
                ),
            )
            assert created is not None
            return created

        if existing.provider_user_id != profile.id:
            has_retained_data = (
                db.query(DataSource)
                .filter(DataSource.user_id == user_id, DataSource.provider == ProviderName.THRONE)
                .first()
                is not None
            )
            if has_retained_data:
                raise ProviderAccountMismatchError(
                    "A different Throne account has retained data; purge it before switching accounts"
                )
        existing.provider_user_id = profile.id
        existing.access_token = ciphertext
        existing.refresh_token = None
        existing.token_expires_at = expires_at
        existing.status = ConnectionStatus.ACTIVE
        existing.updated_at = now
        db.add(existing)
        db.commit()
        db.refresh(existing)
        return existing
