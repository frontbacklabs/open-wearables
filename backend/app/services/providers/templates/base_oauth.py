import hashlib
import json
import secrets
from abc import ABC, abstractmethod
from base64 import b64encode, urlsafe_b64encode
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote

import httpx
from redis import Redis
from starlette.status import HTTP_400_BAD_REQUEST, HTTP_401_UNAUTHORIZED, HTTP_429_TOO_MANY_REQUESTS

from app.database import DbSession
from app.integrations.redis_client import get_redis_client
from app.models import UserConnection
from app.repositories.user_connection_repository import UserConnectionRepository
from app.repositories.user_repository import UserRepository
from app.schemas.auth import AuthenticationMethod, ConnectionStatus
from app.schemas.enums.provider import PURGE_ON_REVOKE  # fork-provider: coros
from app.schemas.model_crud.credentials import (
    OAuthState,
    OAuthTokenResponse,
    ProviderCredentials,
    ProviderEndpoints,
)
from app.schemas.model_crud.user_management import UserConnectionCreate
from app.services.outgoing_webhooks.events import on_connection_created, on_connection_revoked
from app.utils.exceptions import (
    InvalidInputError,
    ProviderAuthRejectedError,
    ProviderError,
    ReauthRequiredError,
    provider_error_from_response,
    provider_label,
)
from app.utils.logging_setup import describe_error
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

# A linked connection's access token is adopted as is only while it stays valid this long
# (api_client.TOKEN_REFRESH_BUFFER); a shorter-lived one is refreshed instead.
_ADOPT_MIN_VALIDITY = timedelta(minutes=5)
# expires_in reported for an adopted token that has no expiry.
_NO_EXPIRY_SECONDS = 10 * 365 * 24 * 3600


class BaseOAuthTemplate(ABC):
    """Base template for OAuth 2.0 authentication flow."""

    def __init__(
        self,
        user_repo: UserRepository,
        connection_repo: UserConnectionRepository,
        provider_name: str,
        api_base_url: str,
    ):
        self.user_repo = user_repo
        self.connection_repo = connection_repo
        self.provider_name = provider_name
        self.api_base_url = api_base_url
        self.state_ttl = 900  # 15 minutes

    @property
    def redis_client(self) -> Redis:
        """Lazy-loaded Redis client."""
        return get_redis_client()

    @property
    @abstractmethod
    def endpoints(self) -> ProviderEndpoints:
        """Returns provider OAuth endpoints configuration."""
        pass

    @property
    @abstractmethod
    def credentials(self) -> ProviderCredentials:
        """Returns provider OAuth credentials."""
        pass

    use_pkce: bool = False
    auth_method: AuthenticationMethod = AuthenticationMethod.BASIC_AUTH
    use_token_scope_fallback: bool = True
    # The provider keeps one live grant per (app, provider account): authorizing or refreshing it from
    # one profile voids the tokens every other profile linked to that account holds, so new grants are
    # written onto all of them and a rejected one is replaced by a linked profile's newer grant.
    shares_grant_across_linked_connections: bool = False

    def get_authorization_url(self, user_id: str, redirect_uri: str | None = None) -> tuple[str, str]:
        """Generates the provider's authorization URL.

        Returns:
            tuple[str, str]: The authorization URL and the state.
        """
        state = secrets.token_urlsafe(32)  # random state 32-bytes (Base64 encoding)

        oauth_state = OAuthState(
            user_id=user_id,
            provider=self.provider_name,
            redirect_uri=redirect_uri,  # Only store if explicitly provided by frontend
        )

        auth_url, pkce_data = self._build_auth_url(state)

        redis_key = f"oauth_state:{state}"
        state_data = oauth_state.model_dump(mode="json")
        if pkce_data:
            state_data.update(pkce_data)
        self.redis_client.setex(redis_key, self.state_ttl, json.dumps(state_data))

        logger.info(
            "OAuth authorization URL generated",
            provider=self.provider_name,
            task="get_authorization_url",
            user_id=str(user_id),
        )

        return auth_url, state

    def handle_callback(self, db: DbSession, code: str, state: str) -> OAuthState:
        """Handles the OAuth callback, exchanges code, and saves the connection."""
        oauth_state, code_verifier = self._validate_state(state)

        if oauth_state.provider != self.provider_name:
            logger.error(
                "Provider mismatch in OAuth state",
                provider=self.provider_name,
                task="handle_callback",
                user_id=str(oauth_state.user_id),
                state_provider=oauth_state.provider,
            )
            raise InvalidInputError("Provider mismatch in state")

        exchange_started_at = datetime.now(timezone.utc)
        token_response = self._exchange_token(code, code_verifier)

        user_info = self._get_provider_user_info(token_response, str(oauth_state.user_id))

        self._save_connection(
            db, oauth_state.user_id, token_response, user_info, oauth_state, exchange_started_at=exchange_started_at
        )

        logger.info(
            "OAuth callback handled successfully",
            provider=self.provider_name,
            task="handle_callback",
            user_id=str(oauth_state.user_id),
        )

        return oauth_state

    def refresh_access_token(
        self, db: DbSession, user_id: str, refresh_token: str, *, revoke_on_failure: bool = True
    ) -> OAuthTokenResponse:
        """Refreshes the access token using the refresh token.

        Pass ``revoke_on_failure=False`` when the caller revokes the connection itself with a
        more specific reason than ``refresh_failed``.
        """
        connection = self.connection_repo.get_by_user_and_provider(db, user_id, self.provider_name)
        # begin fork-provider: coros
        if self.provider_name in PURGE_ON_REVOKE:
            # Serialize with reauthorization too, which does not take the Redis refresh lock.
            connection = self.connection_repo.lock_connection(db, user_id, self.provider_name, ConnectionStatus.ACTIVE)
            if not connection or connection.refresh_token != refresh_token:
                raise ProviderError(self.provider_name, "OAuth grant changed during refresh")
        # end fork-provider: coros
        spent_at = connection.updated_at if connection else None
        # The grant belongs to the account the connection is linked to now: a concurrent
        # re-authorization may move the connection to another account before this refresh returns.
        provider_user_id = connection.provider_user_id if connection else None
        requested_at = datetime.now(timezone.utc)
        try:
            token_response = self._request_refresh(user_id, refresh_token)
        except ProviderAuthRejectedError as e:
            # begin fork-provider: coros
            # A valid replacement client can get invalid_grant for the old client's token.
            if self.provider_name in PURGE_ON_REVOKE and (
                not connection
                or not connection.oauth_client_id
                or connection.oauth_client_id != self.credentials.client_id
            ):
                raise ProviderError(self.provider_name, request_rejected=False) from None
            # end fork-provider: coros
            if healed := self._adopt_linked_grant(db, user_id, connection, provider_user_id, refresh_token, spent_at):
                return healed
            if revoke_on_failure:
                self.revoke_connection(db, user_id, reason="refresh_failed")
            raise ReauthRequiredError(self.provider_name, user_id, "Refresh token rejected") from e

        self._store_refreshed_grant(
            db, user_id, connection, provider_user_id, token_response, refresh_token, requested_at
        )
        logger.info(
            "OAuth token refreshed successfully",
            provider=self.provider_name,
            task="refresh_access_token",
            user_id=str(user_id),
        )
        return token_response

    def _request_refresh(self, user_id: str, refresh_token: str) -> OAuthTokenResponse:
        """POST a refresh request. Raises ProviderAuthRejectedError when the refresh token is dead."""
        data, headers = self._prepare_refresh_request(refresh_token)

        try:
            response = httpx.post(
                self.endpoints.token_url,
                data=data,
                headers=headers,
                timeout=30.0,
            )
            response.raise_for_status()
            return OAuthTokenResponse.model_validate(response.json())
        except httpx.HTTPStatusError as e:
            logger.error(
                "Failed to refresh OAuth token",
                provider=self.provider_name,
                task="refresh_access_token",
                user_id=str(user_id),
                status_code=e.response.status_code,
                error=describe_error(e),
            )
            # 400/401 = refresh token is dead
            if e.response.status_code in (HTTP_400_BAD_REQUEST, HTTP_401_UNAUTHORIZED):
                raise ProviderAuthRejectedError(self.provider_name, upstream_body=e.response.text) from e
            raise provider_error_from_response(self.provider_name, e.response.status_code, e.response.text) from e
        except (httpx.RequestError, ValueError) as e:
            # no response, or one that isn't a token (ValueError covers bad JSON and validation)
            logger.warning(
                "OAuth token refresh failed",
                provider=self.provider_name,
                task="refresh_access_token",
                user_id=str(user_id),
                error=describe_error(e),
            )
            raise ProviderError(self.provider_name, f"{provider_label(self.provider_name)} token refresh failed") from e

    def _store_refreshed_grant(
        self,
        db: DbSession,
        user_id: str,
        connection: UserConnection | None,
        provider_user_id: str | None,
        token_response: OAuthTokenResponse,
        spent_refresh_token: str,
        requested_at: datetime,
    ) -> None:
        """Store a refreshed grant on the connection and, if the grant is shared, on its linked connections."""
        if not connection:
            return
        # begin fork-provider: coros
        if self.provider_name in PURGE_ON_REVOKE:
            connection.oauth_client_id = self.credentials.client_id
        # end fork-provider: coros
        # Keep the old refresh token if the provider didn't rotate it.
        refresh_token = token_response.refresh_token or spent_refresh_token
        self.connection_repo.update_tokens(
            db, connection, token_response.access_token, refresh_token, token_response.expires_in
        )
        if provider_user_id:
            self._share_grant_with_linked(
                db,
                user_id,
                provider_user_id,
                token_response.access_token,
                refresh_token,
                token_response.expires_in,
                written_before=requested_at,
            )

    def _share_grant_with_linked(
        self,
        db: DbSession,
        user_id: str,
        provider_user_id: str,
        access_token: str,
        refresh_token: str | None,
        expires_in: int,
        *,
        written_before: datetime,
    ) -> None:
        """Write a new grant onto the other active connections to the same provider account.

        Only for providers that keep one live grant per (app, provider account)
        (``shares_grant_across_linked_connections``): there, the grant one profile just got
        has voided the tokens every linked profile holds.
        """
        if not self.shares_grant_across_linked_connections:
            return
        shared = self.connection_repo.share_tokens_with_linked(
            db,
            self.provider_name,
            provider_user_id,
            user_id,
            access_token,
            refresh_token,
            datetime.now(timezone.utc) + timedelta(seconds=expires_in),
            written_before,
        )
        if shared:
            logger.info(
                "Shared grant with linked connections",
                provider=self.provider_name,
                action="share_linked_grant",
                user_id=str(user_id),
                linked_count=shared,
            )

    def _adopt_linked_grant(
        self,
        db: DbSession,
        user_id: str,
        connection: UserConnection | None,
        provider_user_id: str | None,
        spent_refresh_token: str,
        spent_at: datetime | None,
    ) -> OAuthTokenResponse | None:
        """After the provider rejected a refresh token, take over a newer grant a linked connection holds.

        A linked profile that authorized or refreshed the shared provider account voided this
        connection's grant; its own grant is the live one. A still-valid access token is adopted
        as is; an expired one is refreshed once. If a linked profile rotated that grant in the
        meantime (rejecting the retry), its newer token is adopted instead. Returns None when no
        linked connection holds a newer grant. Takes no linked profile's refresh lock while the
        caller holds this one's, so two linked refreshes can't deadlock.
        """
        if not self.shares_grant_across_linked_connections or not connection or not provider_user_id:
            return None
        for retried in (False, True):
            grant = self.connection_repo.get_newest_linked_grant(
                db, self.provider_name, provider_user_id, spent_refresh_token, spent_at
            )
            if grant is None:
                return None
            access_token, refresh_token, token_expires_at, written_at = grant
            now = datetime.now(timezone.utc)
            if token_expires_at is None or token_expires_at > now + _ADOPT_MIN_VALIDITY:
                expires_in = int((token_expires_at - now).total_seconds()) if token_expires_at else _NO_EXPIRY_SECONDS
                self.connection_repo.update_tokens(db, connection, access_token, refresh_token, expires_in)
                logger.info(
                    "Adopted linked connection's grant",
                    provider=self.provider_name,
                    action="adopt_linked_grant",
                    user_id=str(user_id),
                    refreshed=False,
                )
                return OAuthTokenResponse(
                    access_token=access_token,
                    token_type="Bearer",
                    refresh_token=refresh_token,
                    expires_in=expires_in,
                )
            if retried:
                return None
            requested_at = datetime.now(timezone.utc)
            try:
                token_response = self._request_refresh(user_id, refresh_token)
            except ProviderAuthRejectedError:
                # A linked profile may have rotated this grant meanwhile: look once more for its newer one.
                spent_refresh_token, spent_at = refresh_token, written_at
                continue
            self._store_refreshed_grant(
                db, user_id, connection, provider_user_id, token_response, refresh_token, requested_at
            )
            logger.info(
                "Adopted linked connection's grant",
                provider=self.provider_name,
                action="adopt_linked_grant",
                user_id=str(user_id),
                refreshed=True,
            )
            return token_response
        return None

    def revoke_connection(self, db: DbSession, user_id: str, *, reason: str) -> None:
        """Mark the connection revoked and emit a connection.revoked webhook."""
        connection = self.connection_repo.get_by_user_and_provider(db, user_id, self.provider_name)
        if not connection or connection.status == ConnectionStatus.REVOKED:
            return
        # begin fork-provider: coros
        if self.provider_name in PURGE_ON_REVOKE:
            connection.access_token = connection.refresh_token = connection.token_expires_at = None
        # end fork-provider: coros
        self.connection_repo.mark_as_revoked(db, connection)
        logger.info(
            "Connection revoked",
            action="connection_revoked",
            reason=reason,
            provider=self.provider_name,
            user_id=str(user_id),
            connection_id=str(connection.id),
        )
        on_connection_revoked(
            user_id=user_id,
            provider=self.provider_name,
            connection_id=connection.id,
            reason=reason,
            revoked_at=connection.updated_at.isoformat(),
        )

    def _build_auth_url(self, state: str) -> tuple[str, dict[str, Any] | None]:
        """Builds the authorization URL.

        Returns:
            tuple: (authorization_url, pkce_data_or_None)
        """
        pkce_data = None
        extra_params = ""

        if self.use_pkce:
            code_verifier, code_challenge = self._generate_pkce_pair()
            extra_params = f"&code_challenge={code_challenge}&code_challenge_method=S256"
            pkce_data = {"code_verifier": code_verifier}

        auth_url = (
            f"{self.endpoints.authorize_url}?"
            f"response_type=code&"
            f"client_id={self.credentials.client_id}&"
            f"redirect_uri={self.credentials.redirect_uri}&"
            f"state={state}"
            f"{extra_params}"
        )

        if self.credentials.default_scope:
            encoded_scope = quote(self.credentials.default_scope)
            auth_url += f"&scope={encoded_scope}"

        # pkce_data will be None for non-PKCE providers
        return auth_url, pkce_data

    def _generate_pkce_pair(self) -> tuple[str, str]:
        """Generates PKCE code verifier and challenge."""
        code_verifier = secrets.token_urlsafe(43)
        challenge_bytes = hashlib.sha256(code_verifier.encode()).digest()
        code_challenge = urlsafe_b64encode(challenge_bytes).decode().rstrip("=")

        return code_verifier, code_challenge

    def peek_state(self, state: str) -> OAuthState | None:
        """The stored state without consuming it, to know where to send the user if the flow fails."""
        state_data = self.redis_client.get(f"oauth_state:{state}")
        if not state_data:
            return None
        state_dict = json.loads(state_data.decode("utf-8") if isinstance(state_data, bytes) else str(state_data))
        state_dict.pop("code_verifier", None)
        return OAuthState.model_validate(state_dict)

    def discard_state(self, state: str) -> None:
        """Drop a state the provider ended with an error; it can never complete."""
        self.redis_client.delete(f"oauth_state:{state}")

    def _validate_state(self, state: str) -> tuple[OAuthState, str | None]:
        """Validates and consumes the OAuth state from Redis."""
        redis_key = f"oauth_state:{state}"
        state_data = self.redis_client.get(redis_key)

        if not state_data:
            raise InvalidInputError("Invalid or expired state parameter")

        # Delete state immediately (one-time use)
        self.redis_client.delete(redis_key)

        # Redis data can be str or bytes, ensure it's str
        state_data_str: str = state_data.decode("utf-8") if isinstance(state_data, bytes) else str(state_data)
        state_dict = json.loads(state_data_str)
        code_verifier = state_dict.pop("code_verifier", None)
        oauth_state = OAuthState.model_validate(state_dict)

        # code_verifier will be None for non-PKCE providers
        return oauth_state, code_verifier

    def _exchange_token(self, code: str, code_verifier: str | None) -> OAuthTokenResponse:
        """Exchanges authorization code for tokens."""
        data, headers = self._prepare_token_request(code, code_verifier)

        try:
            response = httpx.post(
                self.endpoints.token_url,
                data=data,
                headers=headers,
                timeout=30.0,
            )
            response.raise_for_status()
            return OAuthTokenResponse.model_validate(response.json())
        except httpx.HTTPStatusError as e:
            logger.error(
                "Failed to exchange authorization code",
                provider=self.provider_name,
                task="exchange_token",
                status_code=e.response.status_code,
                error=describe_error(e),
            )
            # a 4xx rejects the code the callback brought; a 5xx or throttle is the provider's
            if e.response.is_server_error or e.response.status_code == HTTP_429_TOO_MANY_REQUESTS:
                raise provider_error_from_response(self.provider_name, e.response.status_code, e.response.text) from e
            raise InvalidInputError("Failed to exchange authorization code") from e
        except (httpx.RequestError, ValueError) as e:
            logger.error(
                "Token exchange failed",
                provider=self.provider_name,
                task="exchange_token",
                error=describe_error(e),
            )
            raise ProviderError(
                self.provider_name, f"{provider_label(self.provider_name)} token exchange failed"
            ) from e

    def _prepare_token_request(self, code: str, code_verifier: str | None) -> tuple[dict, dict]:
        """Prepares the token exchange request. Default implementation uses Basic Auth."""

        token_data = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": self.credentials.redirect_uri,
        }

        if self.use_pkce and code_verifier:
            token_data["code_verifier"] = code_verifier

        if self.auth_method == AuthenticationMethod.BODY:
            token_data["client_id"] = self.credentials.client_id
            token_data["client_secret"] = self.credentials.client_secret
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
        else:
            headers = self._get_basic_auth_headers()

        return token_data, headers

    def _prepare_refresh_request(self, refresh_token: str) -> tuple[dict, dict]:
        """Prepares the token refresh request. Default implementation uses Basic Auth."""
        token_data = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        }

        if self.auth_method == AuthenticationMethod.BODY:
            token_data["client_id"] = self.credentials.client_id
            token_data["client_secret"] = self.credentials.client_secret
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
        else:
            headers = self._get_basic_auth_headers()

        return token_data, headers

    def _get_basic_auth_headers(self) -> dict:
        """Generates Basic Auth headers for token requests."""
        credentials = f"{self.credentials.client_id}:{self.credentials.client_secret}"
        b64_credentials = b64encode(credentials.encode()).decode()

        return {
            "Authorization": f"Basic {b64_credentials}",
            "Content-Type": "application/x-www-form-urlencoded",
        }

    def deregister_user(self, access_token: str, provider_user_id: str | None = None) -> None:
        """Notify provider that user is disconnecting. Override in subclasses that support deregistration."""
        logger.warning(
            "Deregistering not supported",
            provider=self.provider_name,
            action="deregister_user",
        )

    def _is_valid_stored_scope(self, scope: str) -> bool:
        """Return whether a previously stored connection scope is valid for this provider.

        Providers whose stored ``scope`` uses a different vocabulary from OAuth token
        scopes (e.g. Garmin API permissions) override this so reconnecting when the
        permissions fetch fails clears stale OAuth token scopes instead of keeping them.
        """
        return True

    def _get_provider_user_info(self, token_response: OAuthTokenResponse, user_id: str) -> dict[str, str | None]:
        """Extracts provider user info. Default implementation returns None."""
        return {"user_id": None, "username": None}

    def _save_connection(
        self,
        db: DbSession,
        user_id: str,
        token_response: OAuthTokenResponse,
        user_info: dict[str, str | None],
        oauth_state: OAuthState,
        *,
        exchange_started_at: datetime | None = None,
    ) -> None:
        """Saves or updates the user connection.

        ``exchange_started_at`` is when the code exchange was sent: a linked connection written
        after it holds a grant at least as new as this one, so it is not overwritten.
        """
        provider_user_id = user_info.get("user_id")
        provider_username = user_info.get("username")

        scope = user_info.get("scope") or (token_response.scope if self.use_token_scope_fallback else None)

        token_expires_at = datetime.now(timezone.utc) + timedelta(seconds=token_response.expires_in)

        existing_connection = self.connection_repo.get_by_user_and_provider(
            db,
            user_id,
            self.provider_name,
        )

        authorized_at = exchange_started_at or datetime.now(timezone.utc)
        if existing_connection:
            was_inactive = existing_connection.status != ConnectionStatus.ACTIVE
            clear_scope = (
                scope is None
                and existing_connection.scope is not None
                and not self._is_valid_stored_scope(existing_connection.scope)
            )
            if (
                self.shares_grant_across_linked_connections
                and provider_user_id
                and existing_connection.provider_user_id != provider_user_id
            ):
                # Re-authorized with another provider account: link the connection to that account so
                # its grant is never shared with the profiles linked to the old one.
                existing_connection.provider_user_id = provider_user_id
            # begin fork-provider: coros
            if self.provider_name in PURGE_ON_REVOKE:
                # Never associate a retained old refresh token with a new authorization.
                existing_connection.refresh_token = token_response.refresh_token
                existing_connection.oauth_client_id = self.credentials.client_id
            # end fork-provider: coros
            # Update tokens, user info, and scope
            self.connection_repo.update_connection_info(
                db,
                existing_connection,
                access_token=token_response.access_token,
                refresh_token=token_response.refresh_token,
                expires_in=token_response.expires_in,
                provider_user_id=provider_user_id,
                provider_username=provider_username,
                scope=scope,
                clear_scope=clear_scope,
            )
            if was_inactive:
                on_connection_created(
                    user_id=user_id,
                    provider=self.provider_name,
                    connection_id=existing_connection.id,
                    connected_at=datetime.now(timezone.utc).isoformat(),
                )
        else:
            connection_create = UserConnectionCreate(
                user_id=user_id,
                provider=self.provider_name,
                provider_user_id=provider_user_id,
                provider_username=provider_username,
                access_token=token_response.access_token,
                refresh_token=token_response.refresh_token,
                token_expires_at=token_expires_at,
                # begin fork-provider: coros
                oauth_client_id=self.credentials.client_id if self.provider_name in PURGE_ON_REVOKE else None,
                # end fork-provider: coros
                scope=scope,
            )
            new_connection = self.connection_repo.create(db, connection_create)
            on_connection_created(
                user_id=user_id,
                provider=self.provider_name,
                connection_id=new_connection.id,  # ty:ignore[missing-union-attribute]
                connected_at=new_connection.created_at.isoformat(),  # ty:ignore[missing-union-attribute]
            )

        if provider_user_id:
            self._share_grant_with_linked(
                db,
                user_id,
                provider_user_id,
                token_response.access_token,
                token_response.refresh_token,
                token_response.expires_in,
                written_before=authorized_at,
            )
