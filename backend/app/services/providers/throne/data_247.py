"""Throne session-list synchronisation."""

from datetime import date, datetime, timedelta, timezone
from math import ceil
from typing import Any, cast
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import delete, text, tuple_
from sqlalchemy.orm import load_only

from app.constants.series_types.throne import THRONE_SCORE_SERIES, THRONE_SERIES
from app.database import DbSession
from app.integrations.rollup_queue import mark_dirty_days, source_deleted_before
from app.models import DataSource, SampleOwner, SeriesSample, UserConnection
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.sample_owners import SAMPLE_KEY, SAMPLE_ORDER
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ComputedBy, PeriodKind, SeriesType
from app.schemas.enums.series_types import get_series_type_id
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.schemas.providers.throne import SessionList, SessionSummary
from app.schemas.sync_status import SyncScope
from app.services.providers.base_strategy import IncompleteSyncError
from app.services.providers.sync_247_result import Sync247Result
from app.services.providers.templates.base_247_data import Base247DataTemplate
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.services.providers.throne.api_key import decrypt_token
from app.services.providers.throne.client import (
    ThroneClient,
    ThroneInvalidArgumentError,
    ThroneRateLimitedError,
    ThroneUnauthorizedError,
)
from app.services.timeseries_service import timeseries_service
from app.utils.context import sync_run_var
from app.utils.dates import local_date
from app.utils.exceptions import ConfigurationError
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

LOOKBACK = timedelta(days=7)
PAGE_SIZE = 200
MAX_PAGE_TOKEN_RESTARTS = 1
_DELETE_BATCH_SIZE = 1000


class ThroneSyncRetryableError(IncompleteSyncError):
    """The complete window was not read; the cursor must not advance."""


class Throne247Data(Base247DataTemplate):
    def __init__(self, provider_name: str, api_base_url: str, client: ThroneClient) -> None:
        super().__init__(provider_name=provider_name, api_base_url=api_base_url, oauth=cast(BaseOAuthTemplate, None))
        self.client = client
        self.connection_repo = UserConnectionRepository()

    # Throne has none of the template's conventional categories; load_and_save_all owns sessions.
    def get_sleep_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_sleep(self, raw_sleep: dict[str, Any], user_id: str) -> dict[str, Any]:
        return {}

    def get_recovery_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_recovery(self, raw_recovery: dict[str, Any], user_id: str) -> dict[str, Any]:
        return {}

    def get_activity_samples(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_activity_samples(
        self, raw_samples: list[dict[str, Any]], user_id: str
    ) -> dict[str, list[dict[str, Any]]]:
        return {}

    def get_daily_activity_statistics(
        self, db: DbSession, user_id: str, start_date: datetime, end_date: datetime
    ) -> list[dict[str, Any]]:
        return []

    def normalize_daily_activity(self, raw_stats: dict[str, Any], user_id: str) -> dict[str, Any]:
        return {}

    @staticmethod
    def _iso(value: datetime) -> str:
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _fetch_window(
        self,
        token: str,
        start: datetime,
        end: datetime,
    ) -> list[SessionSummary]:
        """Read every page once; a rejected page token restarts the complete read once."""
        sessions: list[SessionSummary] = []
        page_token: str | None = None
        seen_page_tokens: set[str] = set()
        restarts = 0
        while True:
            try:
                page = SessionList.model_validate(
                    self.client.list_sessions(
                        token,
                        start_after=self._iso(start),
                        start_before=self._iso(end),
                        page_token=page_token,
                    )
                )
            except ValidationError:
                # from None: pydantic validation errors echo the malformed session's health values.
                raise ThroneSyncRetryableError("invalid throne session payload") from None
            except ThroneInvalidArgumentError as e:
                if page_token is not None and restarts < MAX_PAGE_TOKEN_RESTARTS:
                    restarts += 1
                    page_token = None
                    seen_page_tokens.clear()
                    sessions = []
                    logger.warning("Throne page token rejected; restarting window read", category="invalid_argument")
                    continue
                raise ThroneSyncRetryableError("incomplete throne session read") from e
            sessions.extend(page.sessions)
            if not page.next_page_token:
                return sessions
            if page.next_page_token in seen_page_tokens:
                raise ThroneSyncRetryableError("throne session pagination repeated a page token")
            seen_page_tokens.add(page.next_page_token)
            page_token = page.next_page_token

    def _sample(
        self, connection: Any, user_id: str, session: SessionSummary, series_type: SeriesType, value: float | int
    ) -> TimeSeriesSampleCreate:
        return TimeSeriesSampleCreate(
            user_id=user_id,
            provider=self.provider_name,
            user_connection_id=connection.id,
            owner_id=session.id,
            recorded_at=session.start_time,
            value=value,
            series_type=series_type,
            source=session.type.value,
        )

    def _samples(self, connection: Any, user_id: str, sessions: list[SessionSummary]) -> list[TimeSeriesSampleCreate]:
        rows: list[TimeSeriesSampleCreate] = []
        for session in sessions:
            for field, series_type in THRONE_SCORE_SERIES.items():
                value = getattr(session.scores, field)
                if value is not None:
                    rows.append(self._sample(connection, user_id, session, series_type, value))
            rows.append(
                self._sample(connection, user_id, session, SeriesType.throne_bowel_movement, int(session.has_stool))
            )
            rows.append(
                self._sample(connection, user_id, session, SeriesType.throne_urination, int(session.has_urination))
            )
        return rows

    @staticmethod
    def _expected_ids(sessions: list[SessionSummary]) -> dict[int, set[str]]:
        expected: dict[int, set[str]] = {get_series_type_id(series_type): set() for series_type in THRONE_SERIES}
        for session in sessions:
            for field, series_type in THRONE_SCORE_SERIES.items():
                if getattr(session.scores, field) is not None:
                    expected[get_series_type_id(series_type)].add(session.id)
            expected[get_series_type_id(SeriesType.throne_bowel_movement)].add(session.id)
            expected[get_series_type_id(SeriesType.throne_urination)].add(session.id)
        return expected

    def _unchanged_connection(self, db: DbSession, user_id: str, ciphertext: str) -> UserConnection | None:
        """The same active credential, row-locked until the write commits.

        A purge or rotation during the provider read must not be overwritten by this sync;
        a purge after the lock waits for the commit and then deletes what it wrote.
        """
        connection = (
            db.query(UserConnection)
            .filter(UserConnection.user_id == user_id, UserConnection.provider == self.provider_name)
            .with_for_update()
            .one_or_none()
        )
        if connection is None or connection.status != ConnectionStatus.ACTIVE or connection.access_token != ciphertext:
            return None
        return connection

    @staticmethod
    def _delete_stale_day_rollups(db: DbSession, stale_rows: list[SeriesSample]) -> None:
        """Remove stale day rows the rollup cannot infer once their last sample is gone."""
        frozen_before = ArchivalSettingRepository().deleted_before(db)
        keys = set()
        source_frozen: dict[UUID, date | None] = {}
        for row in stale_rows:
            if row.data_source_id not in source_frozen:
                try:
                    source_frozen[row.data_source_id] = source_deleted_before(row.data_source_id)
                except Exception:
                    # If the in-progress retention watermark cannot be read, the correct frozen
                    # set is unknown. Make the whole read incomplete instead of choosing between
                    # deleting frozen rollups and keeping deleted data in fresh rollups.
                    logger.warning("Throne retention watermark unavailable", category="unavailable")
                    raise ThroneSyncRetryableError("throne retention watermark unavailable") from None
            row_frozen = source_frozen[row.data_source_id]
            if frozen_before is not None and (row_frozen is None or frozen_before > row_frozen):
                row_frozen = frozen_before
            day = local_date(row.recorded_at, row.zone_offset)
            if row_frozen is None or day >= row_frozen:
                keys.add((row.data_source_id, row.series_type_definition_id, day))
        for source_id, type_id, day in keys:
            db.execute(
                text(
                    """
                    DELETE FROM series_aggregate
                    WHERE data_source_id = :source_id AND computed_by = :computed_by AND period_kind = :period_kind
                      AND series_type_definition_id = :type_id
                      AND ((period_start AT TIME ZONE 'UTC') + zone_offset::interval)::date = :day
                    """
                ),
                {
                    "source_id": source_id,
                    "type_id": type_id,
                    "day": day,
                    "computed_by": ComputedBy.OPEN_WEARABLES,
                    "period_kind": PeriodKind.DAY,
                },
            )

    def _delete_stale(
        self, db: DbSession, user_id: str, sessions: list[SessionSummary], start: datetime, end: datetime
    ) -> int:
        """Delete only after a complete read: dropped session ids and newly-null scores."""
        expected = self._expected_ids(sessions)
        type_ids = sorted(expected)
        rows = (
            db.query(SeriesSample, SampleOwner.owner_id)
            .join(SampleOwner, SAMPLE_KEY)
            .join(DataSource, SeriesSample.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == self.provider_name,
                SeriesSample.series_type_definition_id.in_(type_ids),
                SeriesSample.recorded_at > start,
                SeriesSample.recorded_at < end,
            )
            .options(load_only(*SAMPLE_ORDER, SeriesSample.zone_offset))
            .order_by(*SAMPLE_ORDER)
            .with_for_update(of=(SeriesSample, SampleOwner))
            .all()
        )
        stale_rows = [row for row, owner in rows if owner not in expected.get(row.series_type_definition_id, set())]
        if stale_rows:
            self._delete_stale_day_rollups(db, stale_rows)
            stale_keys = [(row.data_source_id, row.series_type_definition_id, row.recorded_at) for row in stale_rows]
            for offset in range(0, len(stale_keys), _DELETE_BATCH_SIZE):
                batch = stale_keys[offset : offset + _DELETE_BATCH_SIZE]
                db.execute(
                    delete(SeriesSample).where(
                        tuple_(
                            SeriesSample.data_source_id,
                            SeriesSample.series_type_definition_id,
                            SeriesSample.recorded_at,
                        ).in_(batch)
                    )
                )
            mark_dirty_days(
                db, {(row.data_source_id, local_date(row.recorded_at, row.zone_offset)) for row in stale_rows}
            )
        return len(stale_rows)

    def _requeue(self, user_id: str, start: datetime, end: datetime, retry_after: float | None) -> None:
        from app.integrations.celery.tasks import sync_vendor_data

        sync_vendor_data.apply_async(
            kwargs={
                "user_id": user_id,
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "providers": [self.provider_name],
                "is_historical": (run := sync_run_var.get()) is not None and run.scope == SyncScope.HISTORICAL,
            },
            countdown=max(1, ceil(retry_after or 60)),
        )

    def load_and_save_all(
        self,
        db: DbSession,
        user_id: str,
        start_time: datetime | str | None = None,
        end_time: datetime | str | None = None,
        is_first_sync: bool = False,
    ) -> Sync247Result:
        start, end = self.resolve_window(start_time, end_time, default_days=365)
        connection = self.connection_repo.get_by_user_and_provider(db, user_id, self.provider_name)
        run = self.sync_run(db, user_id, fatal=(ThroneSyncRetryableError,))
        if connection is None or connection.access_token is None:
            return run.result
        if not is_first_sync and connection.last_synced_at is not None:
            start = min(start, connection.last_synced_at - LOOKBACK)

        ciphertext = connection.access_token
        try:
            token = decrypt_token(ciphertext)
        except ConfigurationError:
            # A missing/malformed deployment key disables Throne only; other providers continue.
            run.result.skip("sessions")
            return run.result

        try:
            sessions = self._fetch_window(token, start, end)
        except ThroneUnauthorizedError:
            if (connection := self._unchanged_connection(db, user_id, ciphertext)) is None:
                run.result.skip("sessions")
                return run.result
            connection.status = ConnectionStatus.REVOKED
            connection.access_token = None
            connection.updated_at = datetime.now(timezone.utc)
            db.add(connection)
            db.commit()
            logger.warning("Throne token rejected during sync", category="unauthenticated", user_id=user_id)
            run.result.skip("sessions")
            return run.result
        except ThroneRateLimitedError as e:
            try:
                self._requeue(user_id, start, end, e.retry_after)
            except Exception as queue_error:
                logger.warning("Throne sync requeue failed", category="unavailable", user_id=user_id)
                raise ThroneSyncRetryableError("throne sync could not be requeued") from queue_error
            logger.warning("Throne sync rate limited", category="rate_limited", user_id=user_id)
            raise ThroneSyncRetryableError("throne sync requeued after rate limit") from e
        except ThroneSyncRetryableError:
            raise
        except Exception as e:
            logger.warning("Throne session read incomplete", category="unavailable", user_id=user_id)
            raise ThroneSyncRetryableError("incomplete throne session read") from e

        if (connection := self._unchanged_connection(db, user_id, ciphertext)) is None:
            run.result.skip("sessions")
            return run.result
        try:
            with run.step("sessions", commit=True) as step:
                counts = timeseries_service.bulk_create_samples(db, self._samples(connection, user_id, sessions))
                deleted = self._delete_stale(db, user_id, sessions, start, end)
                step.record(counts, skipped=deleted)
        except ThroneSyncRetryableError:
            db.rollback()
            raise
        return run.result
