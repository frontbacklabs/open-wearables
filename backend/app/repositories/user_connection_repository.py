from datetime import datetime, timedelta, timezone
from typing import cast
from uuid import uuid4

from sqlalchemy import CursorResult, and_, func, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Query
from sqlalchemy.orm.exc import MultipleResultsFound

from app.database import DbSession
from app.models import DataSource, HealthScore, UserConnection  # fork-provider: coros
from app.repositories.repositories import CrudRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.auth.connection_status import ConnectionSyncIssue  # fork: withings-plus-required
from app.schemas.enums import SdkConnectionOutcome
from app.schemas.model_crud.user_management import (
    UserConnectionCreate,
    UserConnectionUpdate,
)
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


class UserConnectionRepository(
    CrudRepository[
        UserConnection,
        UserConnectionCreate,
        UserConnectionUpdate,
    ],
):
    """Repository for managing OAuth user connections to fitness providers."""

    def __init__(self, model: type[UserConnection] = UserConnection):
        super().__init__(model)

    def get_active_count(self, db_session: DbSession) -> int:
        """Get total count of active connections."""
        count = func.count(self.model.id)
        query = db_session.query(count).filter(self.model.status == ConnectionStatus.ACTIVE)
        return query.scalar() or 0

    def get_active_count_in_range(
        self,
        db_session: DbSession,
        start_date: datetime,
        end_date: datetime,
    ) -> int:
        """Get count of active connections created within a date range."""
        return (
            db_session.query(func.count(self.model.id))
            .filter(
                and_(
                    self.model.status == ConnectionStatus.ACTIVE,
                    self.model.created_at >= start_date,
                    self.model.created_at < end_date,
                ),
            )
            .scalar()
            or 0
        )

    def get_users_with_active_conn_count(self, db_session: DbSession) -> int:
        """Count of distinct users with at least one active connection."""
        return (
            db_session.query(func.count(func.distinct(self.model.user_id)))
            .filter(self.model.status == ConnectionStatus.ACTIVE)
            .scalar()
            or 0
        )

    def get_users_with_multi_active_conn_count(self, db_session: DbSession) -> int:
        """Count of distinct users with more than one active connection."""
        subq = (
            select(self.model.user_id)
            .where(self.model.status == ConnectionStatus.ACTIVE)
            .group_by(self.model.user_id)
            .having(func.count(self.model.id) > 1)
            .subquery()
        )
        return db_session.query(func.count()).select_from(subq).scalar() or 0

    def get_top_providers_by_active_conn(
        self,
        db_session: DbSession,
        limit: int = 3,
    ) -> list[tuple[str, int]]:
        """Top providers by active connection count, returns (provider, count) pairs."""
        rows = (
            db_session.query(self.model.provider, func.count(self.model.id).label("cnt"))
            .filter(self.model.status == ConnectionStatus.ACTIVE)
            .group_by(self.model.provider)
            .order_by(func.count(self.model.id).desc())
            .limit(limit)
            .all()
        )
        return [(row.provider, row.cnt) for row in rows]

    def get_by_user_and_provider(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
    ) -> UserConnection | None:
        """Get connection for specific user and provider."""
        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.user_id == user_id,
                    self.model.provider == provider,
                ),
            )
            .one_or_none()
        )

    def get_active_connection(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
    ) -> UserConnection | None:
        """Get active connection for specific user and provider."""
        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.user_id == user_id,
                    self.model.provider == provider,
                    self.model.status == ConnectionStatus.ACTIVE,
                ),
            )
            .one_or_none()
        )

    def _active_by_provider_external_id(
        self, db_session: DbSession, provider: str, provider_user_id: str
    ) -> Query[UserConnection]:
        """Base query: active connections for a given (provider, provider_user_id) pair.

        Ordered by created_at asc, id asc so the oldest connection is always
        index 0 — stable primary attribution in webhook fan-out across query
        plans and restarts.
        """
        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.provider == provider,
                    self.model.provider_user_id == provider_user_id,
                    self.model.status == ConnectionStatus.ACTIVE,
                )
            )
            .order_by(self.model.created_at.asc(), self.model.id.asc())
        )

    def get_all_by_provider_user_id(
        self,
        db_session: DbSession,
        provider: str,
        provider_user_id: str,
    ) -> list[UserConnection]:
        """Get all active connections sharing the same external provider account.

        Used for multi-account sync fan-out: one provider account connected to
        several OpenWearables profiles.
        """
        query = self._active_by_provider_external_id(db_session, provider, provider_user_id)
        return query.all()

    def get_by_provider_user_id(
        self,
        db_session: DbSession,
        provider: str,
        provider_user_id: str,
    ) -> UserConnection | None:
        """Get connection by provider and provider's user ID.

        Useful for webhook processing where we receive provider's user ID
        and need to find our internal user.
        """
        try:
            return self._active_by_provider_external_id(
                db_session,
                provider,
                provider_user_id,
            ).one_or_none()
        except MultipleResultsFound:
            logger.warning(
                "Multiple active connections found for provider_user_id — returning first",
                provider=provider,
                provider_user_id=provider_user_id,
            )
            return self._active_by_provider_external_id(
                db_session,
                provider,
                provider_user_id,
            ).first()

    def get_by_provider_username(
        self,
        db_session: DbSession,
        provider: str,
        provider_username: str,
    ) -> UserConnection | None:
        """Get connection by provider and provider's display username.

        Used by Suunto webhooks — the ``username`` field in the payload matches
        the ``user`` JWT claim stored as ``provider_username``.
        """
        try:
            return (
                db_session.query(self.model)
                .filter(
                    and_(
                        self.model.provider == provider,
                        self.model.provider_username == provider_username,
                        self.model.status == ConnectionStatus.ACTIVE,
                    ),
                )
                .one_or_none()
            )
        except MultipleResultsFound:
            logger.warning(
                "Multiple active connections found for provider_username — returning first",
                provider=provider,
            )
            return (
                db_session.query(self.model)
                .filter(
                    and_(
                        self.model.provider == provider,
                        self.model.provider_username == provider_username,
                        self.model.status == ConnectionStatus.ACTIVE,
                    ),
                )
                .first()
            )

    def get_linked_user_ids(
        self,
        db_session: DbSession,
        exclude_user_id: str,
        provider_pairs: list[tuple[str, str]],
    ) -> dict[tuple[str, str], list[str]]:
        """For a list of (provider, provider_user_id) pairs, return other active OW users
        sharing the same external account, grouped by pair."""
        if not provider_pairs:
            return {}
        rows = (
            db_session.query(self.model.provider, self.model.provider_user_id, self.model.user_id)
            .filter(
                and_(
                    self.model.status == ConnectionStatus.ACTIVE,
                    self.model.user_id != exclude_user_id,
                    tuple_(self.model.provider, self.model.provider_user_id).in_(provider_pairs),
                )
            )
            .all()
        )
        result: dict[tuple[str, str], list[str]] = {}
        for provider, provider_user_id, linked_user_id in rows:
            if provider_user_id is None:
                continue
            result.setdefault((provider, provider_user_id), []).append(linked_user_id)
        return result

    def get_by_user_id(
        self,
        db_session: DbSession,
        user_id: str,
    ) -> list[UserConnection]:
        """Get all connections for a specific user."""
        return (
            db_session.query(self.model)
            .filter(self.model.user_id == user_id)
            .order_by(self.model.created_at.desc())
            .all()
        )

    def get_expiring_tokens(
        self,
        db_session: DbSession,
        minutes_threshold: int = 5,
    ) -> list[UserConnection]:
        """Get connections with tokens expiring soon (for background refresh)."""
        now = datetime.now(timezone.utc)

        threshold_time = now + timedelta(minutes=minutes_threshold)

        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.status == ConnectionStatus.ACTIVE,
                    self.model.token_expires_at <= threshold_time,
                ),
            )
            .all()
        )

    # begin fork-provider: coros
    def lock_connection(
        self, db: DbSession, user_id: str, provider: str, status: ConnectionStatus
    ) -> UserConnection | None:
        return db.scalar(
            select(UserConnection)
            .where(
                UserConnection.user_id == user_id, UserConnection.provider == provider, UserConnection.status == status
            )
            # Not FOR UPDATE: a sync inserting a source key-shares this row while it holds the source lock
            # the purge takes next, so the two would deadlock.
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )

    def revoked_users_with_data(self, db: DbSession, provider: str) -> list[str]:
        # MCP sleep scores can exist without a data source.
        sources = select(DataSource.id).where(
            DataSource.user_id == UserConnection.user_id, DataSource.provider == provider
        )
        scores = select(HealthScore.id).where(
            HealthScore.user_id == UserConnection.user_id, HealthScore.provider == provider
        )
        return list(
            db.scalars(
                select(UserConnection.user_id).where(
                    UserConnection.provider == provider,
                    UserConnection.status == ConnectionStatus.REVOKED,
                    or_(sources.exists(), scores.exists()),
                )
            )
        )

    # end fork-provider: coros

    def disconnect(self, db_session: DbSession, user_id: str, provider: str) -> int:
        """Revoke a provider connection and clear its tokens.

        Returns the number of connections that went from non-revoked to revoked. Tokens are
        cleared even on an already revoked connection, e.g. one revoked by a failed token
        refresh during provider deregistration.
        """
        result = cast(
            CursorResult[tuple[()]],
            db_session.execute(
                update(UserConnection)
                .where(
                    and_(
                        UserConnection.user_id == user_id,
                        UserConnection.provider == provider,
                        UserConnection.status != ConnectionStatus.REVOKED,
                    ),
                )
                .values(
                    status=ConnectionStatus.REVOKED,
                    access_token=None,
                    refresh_token=None,
                    token_expires_at=None,
                    updated_at=datetime.now(timezone.utc),
                ),
            ),
        )
        db_session.execute(
            update(UserConnection)
            .where(
                and_(
                    UserConnection.user_id == user_id,
                    UserConnection.provider == provider,
                    or_(UserConnection.access_token.is_not(None), UserConnection.refresh_token.is_not(None)),
                ),
            )
            .values(access_token=None, refresh_token=None, token_expires_at=None),
        )
        db_session.commit()
        return result.rowcount

    def mark_as_revoked(self, db_session: DbSession, connection: UserConnection) -> UserConnection:
        """Mark connection as revoked (when refresh token fails)."""
        connection.status = ConnectionStatus.REVOKED
        connection.updated_at = datetime.now(timezone.utc)
        db_session.add(connection)
        db_session.commit()
        db_session.refresh(connection)
        return connection

    def update_scope(
        self,
        db_session: DbSession,
        connection: UserConnection,
        scope: str | None,
    ) -> UserConnection:
        """Update connection scope (e.g. when user changes permissions on Garmin Connect)."""
        connection.scope = scope
        connection.updated_at = datetime.now(timezone.utc)
        db_session.add(connection)
        db_session.commit()
        db_session.refresh(connection)
        return connection

    def update_tokens(
        self,
        db_session: DbSession,
        connection: UserConnection,
        access_token: str,
        refresh_token: str | None,
        expires_in: int,
    ) -> UserConnection:
        """Update connection with new tokens after refresh."""

        connection.access_token = access_token
        if refresh_token:
            connection.refresh_token = refresh_token
        connection.token_expires_at = datetime.now(timezone.utc) + timedelta(seconds=expires_in)
        connection.updated_at = datetime.now(timezone.utc)
        db_session.add(connection)
        db_session.commit()
        db_session.refresh(connection)
        return connection

    def update_connection_info(
        self,
        db_session: DbSession,
        connection: UserConnection,
        access_token: str,
        refresh_token: str | None,
        expires_in: int,
        provider_user_id: str | None = None,
        provider_username: str | None = None,
        scope: str | None = None,
        *,
        clear_scope: bool = False,
    ) -> UserConnection:
        """Update connection with new tokens and user info."""
        connection.access_token = access_token
        if refresh_token:
            connection.refresh_token = refresh_token
        connection.token_expires_at = datetime.now(timezone.utc) + timedelta(seconds=expires_in)

        if provider_user_id and not connection.provider_user_id:
            connection.provider_user_id = provider_user_id
        if provider_username and not connection.provider_username:
            connection.provider_username = provider_username
        if scope and connection.scope != scope:
            connection.scope = scope
        elif clear_scope:
            connection.scope = None

        connection.status = ConnectionStatus.ACTIVE
        connection.updated_at = datetime.now(timezone.utc)
        db_session.add(connection)
        db_session.commit()
        db_session.refresh(connection)
        return connection

    def share_tokens_with_linked(
        self,
        db_session: DbSession,
        provider: str,
        provider_user_id: str,
        exclude_user_id: str,
        access_token: str,
        refresh_token: str | None,
        token_expires_at: datetime,
        written_before: datetime,
    ) -> int:
        """Write one grant onto every other active connection to the same provider account.

        Rows written at or after ``written_before`` are left alone: they may already hold a newer
        grant than this one (an authorization or refresh that finished meanwhile). One UPDATE, so
        no sibling's refresh lock is taken; a sibling refreshing concurrently with the grant this
        replaces is rejected by the provider and adopts this grant (``get_newest_linked_grant``).
        """
        values: dict[str, object] = {
            "access_token": access_token,
            "token_expires_at": token_expires_at,
            "updated_at": datetime.now(timezone.utc),
        }
        if refresh_token:
            values["refresh_token"] = refresh_token
        result = cast(
            CursorResult,
            db_session.execute(
                update(self.model)
                .where(
                    self.model.provider == provider,
                    self.model.provider_user_id == provider_user_id,
                    self.model.status == ConnectionStatus.ACTIVE,
                    self.model.user_id != exclude_user_id,
                    self.model.updated_at < written_before,
                )
                .values(**values)
                .execution_options(synchronize_session="fetch")
            ),
        )
        db_session.commit()
        return result.rowcount

    def get_newest_linked_grant(
        self,
        db_session: DbSession,
        provider: str,
        provider_user_id: str,
        spent_refresh_token: str,
        written_after: datetime | None,
    ) -> tuple[str, str, datetime | None, datetime] | None:
        """The newest grant an active connection to this provider account holds other than the spent one.

        Returns ``(access_token, refresh_token, token_expires_at, updated_at)``, or None. Includes the
        caller's own row, which a linked profile may have rewritten since it was read. Reads the columns
        rather than the entities, so the session's identity map can't serve stale tokens.
        """
        query = (
            db_session.query(
                self.model.access_token,
                self.model.refresh_token,
                self.model.token_expires_at,
                self.model.updated_at,
            )
            .filter(
                self.model.provider == provider,
                self.model.provider_user_id == provider_user_id,
                self.model.status == ConnectionStatus.ACTIVE,
                self.model.access_token.is_not(None),
                self.model.refresh_token.is_not(None),
            )
            .order_by(self.model.updated_at.desc())
        )
        if written_after is not None:
            query = query.filter(self.model.updated_at > written_after)
        for access_token, refresh_token, token_expires_at, updated_at in query.all():
            if access_token and refresh_token and refresh_token != spent_refresh_token:
                return access_token, refresh_token, token_expires_at, updated_at
        return None

    def reload_tokens(self, db_session: DbSession, connection: UserConnection) -> None:
        """Re-read the token columns another worker may have written, keeping unflushed changes to the rest."""
        db_session.refresh(connection, attribute_names=["access_token", "refresh_token", "token_expires_at"])

    # begin fork: withings-plus-required
    def set_sync_issue(self, db: DbSession, user_id: str, provider: str, value: ConnectionSyncIssue | None) -> None:
        """Best-effort metadata update after the pull or OAuth grant has been saved."""
        try:
            db.execute(
                update(UserConnection)
                .where(
                    UserConnection.user_id == user_id,
                    UserConnection.provider == provider,
                    UserConnection.sync_issue.is_distinct_from(value),
                )
                # Linked profiles use updated_at to order grants. An issue never rotates tokens.
                .values(sync_issue=value)
            )
            db.commit()
        except Exception:
            db.rollback()
            logger.exception("Failed to update connection sync issue", provider=provider, user_id=user_id)

    # end fork: withings-plus-required

    def update_last_synced_at(self, db_session: DbSession, connection: UserConnection) -> UserConnection:
        """Update the last synced timestamp."""
        connection.last_synced_at = datetime.now(timezone.utc)
        db_session.add(connection)
        db_session.commit()
        db_session.refresh(connection)
        return connection

    def advance_last_synced_at(
        self,
        db_session: DbSession,
        connection: UserConnection,
        not_before: datetime,
    ) -> None:
        """Move ``last_synced_at`` forward to at least ``not_before``.

        The GREATEST keeps a newer cursor written by a concurrent pull or
        webhook from being regressed. Does not commit — the caller owns the
        transaction.
        """
        db_session.execute(
            update(self.model)
            .where(self.model.id == connection.id)
            .values(last_synced_at=func.greatest(self.model.last_synced_at, not_before))
            .execution_options(synchronize_session=False)
        )
        db_session.refresh(connection)

    def get_all_active_by_user(self, db_session: DbSession, user_id: str) -> list[UserConnection]:
        """Get all active connections for a specific user."""
        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.user_id == user_id,
                    self.model.status == ConnectionStatus.ACTIVE,
                ),
            )
            .all()
        )

    def get_all_active_by_provider(self, db_session: DbSession, provider: str) -> list[UserConnection]:
        return (
            db_session.query(self.model)
            .filter(
                and_(
                    self.model.provider == provider,
                    self.model.status == ConnectionStatus.ACTIVE,
                ),
            )
            .all()
        )

    def get_all_active_users(self, db_session: DbSession, providers: list[str] | None = None) -> list[str]:
        """Unique user IDs with an active connection, optionally only to one of ``providers``."""
        query = db_session.query(self.model.user_id).filter(self.model.status == ConnectionStatus.ACTIVE)
        if providers is not None:
            query = query.filter(self.model.provider.in_(providers))
        return [row.user_id for row in query.distinct().all()]

    def ensure_sdk_connection(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
    ) -> tuple[UserConnection, SdkConnectionOutcome]:
        """Ensure an SDK-based connection exists for a user and provider.

        SDK-based providers (like Apple Health) don't use OAuth tokens.
        This method creates or returns an existing connection without tokens.

        Returns the connection and which branch was taken, so the caller can emit
        ``connection.created`` only on a real state change. The upload path calls
        this on every batch, so EXISTING must stay silent.
        """
        existing = self.get_by_user_and_provider(db_session, user_id, provider)
        if existing is None:
            # Create new SDK connection (no tokens needed). A user's first batches can be processed
            # at once and all find no row above, so the insert must not fail when another one wins.
            now = datetime.now(timezone.utc)
            connection = db_session.scalars(
                insert(self.model)
                .values(
                    id=uuid4(),
                    user_id=user_id,
                    provider=provider,
                    status=ConnectionStatus.ACTIVE,
                    created_at=now,
                    updated_at=now,
                )
                .on_conflict_do_nothing(index_elements=["user_id", "provider"])
                .returning(self.model)
            ).one_or_none()
            db_session.commit()
            if connection is not None:
                db_session.refresh(connection)
                return connection, SdkConnectionOutcome.CREATED
            # Another batch won the insert. Its row may have been revoked since, so check it below.
            existing = cast(UserConnection, self.get_by_user_and_provider(db_session, user_id, provider))

        # Reactivate if revoked
        if existing.status != ConnectionStatus.ACTIVE:
            existing.status = ConnectionStatus.ACTIVE
            existing.updated_at = datetime.now(timezone.utc)
            db_session.add(existing)
            db_session.commit()
            db_session.refresh(existing)
            return existing, SdkConnectionOutcome.REACTIVATED
        return existing, SdkConnectionOutcome.EXISTING
