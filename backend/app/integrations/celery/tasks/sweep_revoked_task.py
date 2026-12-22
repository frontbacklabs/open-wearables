"""Detect rejected grants and retry provider purges, including late sync writes."""

from datetime import UTC, datetime, timedelta

from celery import shared_task

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.schemas.enums.provider import PURGE_ON_REVOKE
from app.services.providers.api_client import _refresh_lock, _refresh_once_per_run
from app.services.providers.factory import ProviderFactory
from app.services.providers.mcp_common.oauth import MCPOAuth
from app.services.user_connection_service import user_connection_service
from app.utils.exceptions import ReauthRequiredError
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


class _ClientMismatchError(Exception):
    """The current registration cannot establish revocation for this grant."""


def _check_grant(oauth: MCPOAuth, user_id: str) -> None:
    provider = oauth.provider_name
    with SessionLocal() as db:
        connection = oauth.connection_repo.get_active_connection(db, user_id, provider)
        if not connection:
            return
        if connection.oauth_client_id != oauth.credentials.client_id:
            raise _ClientMismatchError
        if not connection.refresh_token:
            return
        token = connection.refresh_token
        updated_at = connection.updated_at

    if oauth.credentials.client_secret:
        if not oauth.refresh_token_inactive(token):
            return
    elif datetime.now(UTC) - updated_at <= timedelta(hours=12):
        # Connect and refresh stamp updated_at. Sync cursor writes only touch last_synced_at.
        return

    # A sync may have rotated the grant during introspection. Read again under its lock.
    with _refresh_lock(provider, user_id), SessionLocal() as db:
        current = oauth.connection_repo.get_active_connection(db, user_id, provider)
        if current and current.refresh_token == token and current.updated_at == updated_at:
            _refresh_once_per_run(db, user_id, provider, oauth, token, revoke_on_failure=True)


@shared_task(name=CeleryTask.SWEEP_REVOKED)
def sweep_revoked() -> None:
    repo = user_connection_service.crud
    for provider in PURGE_ON_REVOKE:
        oauth = ProviderFactory().get_provider(provider.value).oauth
        if isinstance(oauth, MCPOAuth) and oauth.credentials.client_id:
            with SessionLocal() as db:
                active = repo.get_all_active_users(db, [provider.value])
            skipped = 0
            for user_id in active:
                try:
                    _check_grant(oauth, user_id)
                except _ClientMismatchError:
                    skipped += 1
                except ReauthRequiredError:
                    pass  # The refresh committed the revocation. Pick it up below.
                except Exception:
                    logger.warning("Grant check failed", provider=provider.value)

            if skipped:
                logger.warning("OAuth registration mismatch", provider=provider.value, count=skipped, alert=True)

        with SessionLocal() as db:
            revoked = repo.revoked_users_with_data(db, provider.value)
        for user_id in revoked:
            try:
                with SessionLocal() as db:
                    user_connection_service.purge_revoked_data(db, user_id, provider)
            except Exception:
                logger.error("Revoked provider purge failed", provider=provider.value, alert=True)
