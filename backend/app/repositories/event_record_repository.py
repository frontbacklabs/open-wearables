import contextlib
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from sqlalchemy import UUID as SQL_UUID
from sqlalchemy import (
    ColumnElement,
    Date,
    Integer,
    Interval,
    String,
    and_,
    asc,
    case,
    cast,
    delete,
    desc,
    func,
    literal_column,
    or_,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Query, defer, selectinload

from app.config import settings
from app.constants.devices_map.device_types import APPLE_SOURCE_APP_PREFIX, is_apple_own_source
from app.constants.series_types.workout_detail_stats import WORKOUT_DETAIL_STATS
from app.database import DbSession
from app.integrations.rollup_queue import mark_dirty_days
from app.models import DataSource, EventRecord, EventRecordAggregate, HealthScore, SleepDetails, WorkoutDetails
from app.models.event_record import EXTERNAL_ID_KEYED_CATEGORIES, EXTERNAL_ID_KEYED_WHERE, TIME_KEYED_WHERE
from app.repositories.data_source_repository import (
    DATA_SOURCE_FIELDS,
    DataSourceIdentity,
    DataSourceRepository,
    waiting_for_syncs,
)
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.health_score_repository import HealthScoreRepository
from app.repositories.local_day import utc_midnight
from app.repositories.repositories import (
    CrudRepository,
    SourceRanking,
    source_filter_conditions,
    utc_bucket_start,
)
from app.repositories.unshared_sources import UNSHARED_PROVIDERS  # fork-provider: coros
from app.schemas.data_type_coverage import CoverageSpan
from app.schemas.enums import (
    ComputedBy,
    EventCategory,
    ProviderName,
    SeriesType,
    TimelineBucket,
    get_series_type_id,
)
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordQueryParams,
    EventRecordUpdate,
    StatColumn,
)
from app.schemas.sync_status import DataTypeKind
from app.utils.conversion import sleep_seconds_to_minutes
from app.utils.dates import as_utc, local_date
from app.utils.pagination import decode_cursor
from app.utils.sleep_overlap import (
    SleepDelivery,
    SleepReplacement,
    SleepSpan,
    StoredSleep,
    counted_shares,
    standing_deliveries,
    weighted_sum,
    weighted_total,
)

# What a provider can revise about a session it already sent; the rest is its identity.
_REFRESHED_FIELDS = ("type", "source_name", "duration_seconds", "start_datetime", "end_datetime", "zone_offset")


def _nap_condition(is_nap: bool) -> ColumnElement[bool]:
    """Match sleep records by nap flag; a missing detail row or NULL flag counts as main sleep."""
    flagged_nap = EventRecord.sleep_detail.has(SleepDetails.is_nap.is_(True))
    return flagged_nap if is_nap else ~flagged_nap


# Categories a bulk insert matches on external_id before the time window
_EXTERNAL_ID_CATEGORIES = frozenset({EventCategory.WORKOUT, EventCategory.SLEEP})


# fork-provider: coros — use the same tie-break as the session rollup before it runs.
_COROS_SESSION_AVG = """
    SELECT avg(points.value) FROM (
        SELECT DISTINCT ON (s.recorded_at) s.value FROM data_source ds
        JOIN series_sample s ON s.data_source_id = ds.id AND s.series_type_definition_id = m.type_id
            AND s.recorded_at >= er.start_datetime AND s.recorded_at <= er.end_datetime
        WHERE ds.user_id = own.user_id AND ds.provider = 'coros'
        ORDER BY s.recorded_at, s.data_source_id
    ) points
"""


def coros_workout_averages(db: DbSession, records: list[UUID]) -> dict[UUID, Decimal]:
    query = text(f"""
        SELECT er.id, ({_COROS_SESSION_AVG}) AS average
        FROM event_record er JOIN data_source own ON own.id = er.data_source_id
        CROSS JOIN (SELECT CAST(:metric AS integer) AS type_id) m
        WHERE er.id = ANY(:records) AND own.provider = 'coros'
    """)
    params = {"records": records, "metric": get_series_type_id(SeriesType.heart_rate)}
    return {row.id: row.average for row in db.execute(query, params) if row.average is not None}


# end fork-provider: coros

# What the user's other devices recorded inside a sleep, for the series the sleep's own device has no value of:
# a sleep logged by an app while a watch measured the night.
# Only the (sleep, series) pairs the sleep lacks: the sleep's own device's readings inside it (rolled up within
# 15 minutes, until then only samples), else the user's other devices'. Scalar subqueries, so the second is read
# only where the first is empty, each one index range: joined plainly, the planner hashes the whole sample table.
_NIGHT_FROM_SAMPLES = text(f"""
    SELECT m.record_id, m.type_id, coalesce(
        -- fork-provider: coros — match the sleep rollup across the user's COROS sources.
        CASE WHEN own.provider = 'coros' THEN ({_COROS_SESSION_AVG}) END,
        -- end fork-provider: coros
        (SELECT avg(s.value) FROM series_sample s
         WHERE s.data_source_id = er.data_source_id AND s.series_type_definition_id = m.type_id
            AND s.recorded_at >= er.start_datetime AND s.recorded_at <= er.end_datetime),
        -- A day value the provider sent at an instant inside the sleep (Oura's SpO2 at 00:00 UTC): a sample before
        -- the aggregate tables, it counted in this average.
        (SELECT avg(coalesce(a.avg, a.last)) FROM series_aggregate a
         WHERE a.data_source_id = er.data_source_id AND a.series_type_definition_id = m.type_id
            AND a.period_kind = 'day' AND a.computed_by = 'provider'
            AND a.period_start >= er.start_datetime AND a.period_start <= er.end_datetime),
        (SELECT avg(s.value) FROM data_source other
         JOIN series_sample s ON s.data_source_id = other.id AND s.series_type_definition_id = m.type_id
            AND s.recorded_at >= er.start_datetime AND s.recorded_at <= er.end_datetime
         -- fork-provider: coros
         WHERE other.user_id = own.user_id AND other.id <> own.id
           AND (other.provider = own.provider OR (
               own.provider <> ALL(CAST(:unshared AS text[]))
               AND other.provider <> ALL(CAST(:unshared AS text[]))
           )))
         -- end fork-provider: coros
    ) AS avg
    FROM unnest(CAST(:record_ids AS uuid[]), CAST(:type_ids AS integer[])) AS m(record_id, type_id)
    JOIN event_record er ON er.id = m.record_id
    JOIN data_source own ON own.id = er.data_source_id
""")

# A night's physiology in a sleep summary, by the key its row carries.
_SLEEP_PHYSIOLOGY = {
    "avg_hr": SeriesType.heart_rate,
    "resting_hr": SeriesType.resting_heart_rate,
    "avg_hrv_sdnn": SeriesType.heart_rate_variability_sdnn,
    "avg_hrv_rmssd": SeriesType.heart_rate_variability_rmssd,
    "avg_resp": SeriesType.respiratory_rate,
    "avg_breathing_disturbances": SeriesType.sleeping_breathing_disturbances,
    "avg_spo2": SeriesType.oxygen_saturation,
}


def _session_stat(series_type: SeriesType, stat: StatColumn, computed_by: ComputedBy) -> ColumnElement:
    """One statistic of the outer query's event record, from event_record_aggregate."""
    return (
        select(getattr(EventRecordAggregate, stat))
        .where(
            EventRecordAggregate.record_id == EventRecord.id,
            EventRecordAggregate.series_type_definition_id == get_series_type_id(series_type),
            EventRecordAggregate.computed_by == computed_by,
        )
        .scalar_subquery()
    )


def _session_sum(series_type: SeriesType) -> ColumnElement:
    """A workout's total of a series: the provider's, else ours from the workout's samples."""
    return func.coalesce(
        _session_stat(series_type, "sum", ComputedBy.PROVIDER),
        _session_stat(series_type, "sum", ComputedBy.OPEN_WEARABLES),
    )


def _first(*values: Decimal | None) -> Decimal | None:
    return next((value for value in values if value is not None), None)


def workout_energy() -> ColumnElement:
    """A workout's calories: the provider's in its declared series, else the provider's figure whose series is
    not established yet (workout_details.energy_burned), else ours from the workout's own energy samples."""
    return func.coalesce(
        _session_stat(SeriesType.total_energy, "sum", ComputedBy.PROVIDER),
        _session_stat(SeriesType.active_energy, "sum", ComputedBy.PROVIDER),
        WorkoutDetails.energy_burned,
        _session_stat(SeriesType.active_energy, "sum", ComputedBy.OPEN_WEARABLES),
    )


class EventRecordRepository(
    CrudRepository[EventRecord, EventRecordCreate, EventRecordUpdate],
):
    def __init__(self, model: type[EventRecord]):
        super().__init__(model)
        self.data_source_repo = DataSourceRepository()

    def _build_creation(
        self, db_session: DbSession, creator: EventRecordCreate
    ) -> tuple[UUID, ProviderName, EventRecord]:
        """Resolve the data source and build the ORM object without touching the session."""
        provider = self.data_source_repo.provider_of(creator)
        if creator.data_source_id:
            data_source_id = creator.data_source_id
            # The referenced source decides the provider, whatever the payload claims:
            # it is what the record is filed under, so coverage must agree with it.
            existing = db_session.get(DataSource, data_source_id)
            if existing is not None:
                # Loaded as a plain str: the column is String, not an enum type.
                with contextlib.suppress(ValueError):
                    provider = ProviderName(existing.provider)
        else:
            data_source = self.data_source_repo.ensure_for_creator(
                db_session, creator, original_source_name=creator.source
            )
            data_source_id = data_source.id

        creation_data = creator.model_dump(exclude=set(DATA_SOURCE_FIELDS))
        creation_data["data_source_id"] = data_source_id
        return data_source_id, provider, self.model(**creation_data)

    def _fetch_existing(
        self, db_session: DbSession, data_source_id: UUID, start: datetime, end: datetime
    ) -> EventRecord | None:
        return (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id == data_source_id,
                self.model.category.not_in(EXTERNAL_ID_KEYED_CATEGORIES),
                self.model.start_datetime == start,
                self.model.end_datetime == end,
            )
            .one_or_none()
        )

    def _external_key(self, creator: EventRecordCreate) -> tuple[str, str, str, str] | None:
        """The user, provider, category and external_id that identify a workout or sleep across deliveries."""
        if creator.category not in _EXTERNAL_ID_CATEGORIES or not creator.external_id or not creator.user_id:
            return None
        provider = self.data_source_repo.provider_of(creator).value
        return creator.user_id, provider, creator.category, creator.external_id

    def _fetch_by_external_id(
        self, db_session: DbSession, creators: list[EventRecordCreate]
    ) -> dict[UUID, EventRecord]:
        """Creator id -> newest stored record of its user, provider and category with its external_id, in one query."""
        keys = {key: creator.id for creator in creators if (key := self._external_key(creator))}
        if not keys:
            return {}
        source_ids = select(DataSource.id).where(
            DataSource.user_id.in_({user_id for user_id, _, _, _ in keys}),
            DataSource.provider.in_({provider for _, provider, _, _ in keys}),
        )
        rows = (
            db_session.query(self.model, DataSource.user_id, DataSource.provider)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                self.model.data_source_id.in_(source_ids.scalar_subquery()),
                self.model.category.in_({category for _, _, category, _ in keys}),
                self.model.external_id.in_({external_id for _, _, _, external_id in keys}),
            )
            .order_by(self.model.created_at.desc())
        )
        found: dict[UUID, EventRecord] = {}
        for record, user_id, provider in rows:
            if creator_id := keys.get((user_id, provider, record.category, record.external_id)):
                found.setdefault(creator_id, record)
        return found

    def adopt_legacy_external_id(
        self, db_session: DbSession, creator: EventRecordCreate, legacy_external_id: str
    ) -> bool:
        """Stamp the canonical external_id onto the one legacy row a workout revises, if there is one.

        Suunto stored workouts under the detail endpoint's numeric workoutId (always 0 there)
        before workoutKey became the external_id. The legacy row is recognised by the creator's
        user and provider plus a near-coincident workout interval — never by the legacy id alone,
        which every Suunto detail delivery shares. Returns True when the row was stamped, so the
        following create() refreshes it in place instead of inserting a differently keyed copy.

        When no legacy row overlaps, several do, or a row already holds the canonical key, nothing
        is stamped: the canonical row refreshes as usual and the legacy copies stay untouched.
        Differently keyed pairs are not expected at rollout — no canonical-keyed Suunto row exists
        before this ships, so the first delivery after deploy stamps the legacy row before any
        copy is inserted. Should a pair ever form, aligning the legacy row's external_id to the
        canonical key lets scripts/data_migrations/dedupe_workouts_by_external_id.py repair it
        with its keep-newest rule.
        """
        if (
            creator.category != EventCategory.WORKOUT
            or not creator.external_id
            or not creator.user_id
            or creator.start_datetime is None
            or creator.end_datetime is None
        ):
            return False
        key = self._external_key(creator)
        if key is None or legacy_external_id in (None, "", creator.external_id):
            return False
        user_id, provider, _category, canonical_id = key
        sources = select(DataSource.id).where(DataSource.user_id == user_id, DataSource.provider == provider)
        overlapping = (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id.in_(sources.scalar_subquery()),
                self.model.category == EventCategory.WORKOUT,
                self.model.external_id == legacy_external_id,
                self.model.start_datetime < creator.end_datetime,
                self.model.end_datetime > creator.start_datetime,
            )
            .all()
        )

        # Overlap alone cannot prove two workouts are the same activity: a distinct workout can
        # overlap one legacy row. Require the intervals to nearly coincide — a revision moves the
        # bounds by seconds, an unrelated workout does not.
        def _utc(dt: datetime) -> datetime:
            # Providers may deliver naive datetimes; storage treats them as UTC.
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)

        creator_start = _utc(creator.start_datetime)
        creator_end = _utc(creator.end_datetime)

        def coincidence(row: EventRecord) -> float:
            start = max(_utc(row.start_datetime), creator_start)
            end = min(_utc(row.end_datetime), creator_end)
            span = max(_utc(row.end_datetime) - _utc(row.start_datetime), creator_end - creator_start)
            overlap = (end - start).total_seconds()
            return overlap / span.total_seconds() if span.total_seconds() > 0 and overlap > 0 else 0.0

        legacy_rows = [row for row in overlapping if coincidence(row) >= 0.9]
        if len(legacy_rows) != 1:
            return False
        canonical_exists = (
            db_session.query(self.model.id)
            .filter(
                self.model.data_source_id.in_(sources.scalar_subquery()),
                self.model.category == EventCategory.WORKOUT,
                self.model.external_id == canonical_id,
            )
            .first()
            is not None
        )
        if canonical_exists:
            return False
        legacy_rows[0].external_id = canonical_id
        db_session.flush()
        return True

    def _refresh_from(
        self, db_session: DbSession, record: EventRecord, creator: EventRecordCreate
    ) -> EventRecord | None:
        """Update a stored workout or sleep to the newest delivery's times, type and source name.

        If another copy already holds those times, that copy is returned instead. If a record under another
        external_id holds them, the delivery is not stored, like an insert that conflicts: None.
        """
        fields = ("type", "source_name", "duration_seconds", "start_datetime", "end_datetime", "zone_offset")
        updates = {field: value for field in fields if (value := getattr(creator, field)) is not None}
        # fork-provider: coros — move only this replay, never label other events sharing the unknown source.
        if creator.device_model and self.data_source_repo.provider_of(creator) == ProviderName.COROS:
            source = db_session.get(DataSource, record.data_source_id)
            if source and source.device_model is None:
                updates["data_source_id"] = self.data_source_repo.ensure_for_creator(db_session, creator).id
        # end fork-provider: coros
        if all(getattr(record, field) == value for field, value in updates.items()):
            return record
        old_end = record.end_datetime
        old_days = local_days(record.data_source_id, record.start_datetime, record.end_datetime, record.zone_offset)
        nested = db_session.begin_nested()
        try:
            for field, value in updates.items():
                setattr(record, field, value)
            db_session.flush()
            nested.commit()
        except IntegrityError:
            nested.rollback()
            db_session.refresh(record)
            holder = self._fetch_existing(
                db_session, record.data_source_id, creator.start_datetime, creator.end_datetime
            )
            return holder if holder is not None and holder.external_id == record.external_id else None
        provider = self.data_source_repo.provider_of(creator)
        if "start_datetime" in updates or "end_datetime" in updates:
            # Coverage only widens on write; a trimmed window must be recomputed from the
            # records left or it keeps claiming days the revision removed.
            data_type_coverage_repository.refresh_events(
                db_session, [(creator.user_id, provider.value, creator.category.value)]
            )
        if record.category == EventCategory.SLEEP and record.end_datetime != old_end:
            # The provider's sleep score sits at the night's end, so the one at the old end would stay as a second
            HealthScoreRepository(HealthScore).drop_provider_sleep_score(db_session, record.data_source_id, old_end)
        self._record_coverage(db_session, [(creator, provider, record.data_source_id)])
        mark_dirty_days(
            db_session,
            [
                *old_days,
                *local_days(record.data_source_id, record.start_datetime, record.end_datetime, record.zone_offset),
            ],
        )
        return record

    def get_by_external_ids(
        self, db_session: DbSession, user_id: str, external_ids: Iterable[str], provider: str | None = None
    ) -> dict[str, EventRecord]:
        """The user's records carrying these provider ids, in one query, by external id."""
        ids = list({external_id for external_id in external_ids if external_id})
        if not ids:
            return {}
        query = (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, self.model.external_id.in_(ids))
        )
        if provider is not None:
            query = query.filter(DataSource.provider == provider)
        return {record.external_id: record for record in query if record.external_id}

    def sleep_windows(
        self, db_session: DbSession, user_id: str, start: datetime, end: datetime, provider: str
    ) -> list[tuple[datetime, datetime]]:
        """Start and end of the user's sleep sessions from this provider that overlap [start, end]."""
        rows = (
            db_session.query(self.model.start_datetime, self.model.end_datetime)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == provider,
                self.model.category == EventCategory.SLEEP,
                self.model.start_datetime < end,
                self.model.end_datetime > start,
            )
            .all()
        )
        return [(row.start_datetime, row.end_datetime) for row in rows]

    def main_sleep_ended_before(
        self, db_session: DbSession, user_id: str, at: datetime, within: timedelta, provider: str
    ) -> EventRecord | None:
        """The user's latest main sleep from this provider that ended at most ``within`` before ``at``."""
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == provider,
                self.model.category == EventCategory.SLEEP,
                _nap_condition(False),
                self.model.end_datetime <= at,
                self.model.end_datetime > at - within,
            )
            .order_by(self.model.end_datetime.desc())
            .first()
        )

    def get_by_external_id(
        self,
        db_session: DbSession,
        user_id: str,
        external_id: str,
        source: str | None = None,
        provider: str | None = None,
    ) -> EventRecord | None:
        """Find a single EventRecord by its provider-assigned external_id."""
        query = (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, self.model.external_id == external_id)
        )
        if source is not None:
            query = query.filter(DataSource.source == source)
        if provider is not None:
            query = query.filter(DataSource.provider == provider)
        return query.one_or_none()

    def delete_by_external_id(
        self,
        db_session: DbSession,
        user_id: str,
        external_id: str,
        source: str | None = None,
        provider: str | None = None,
    ) -> int:
        """Delete EventRecord(s) matching external_id for a user in a single query.

        Returns the number of rows deleted.
        """
        source_ids_query = db_session.query(DataSource.id).filter(DataSource.user_id == user_id)
        if source is not None:
            source_ids_query = source_ids_query.filter(DataSource.source == source)
        if provider is not None:
            source_ids_query = source_ids_query.filter(DataSource.provider == provider)

        deleted = db_session.execute(
            delete(self.model)
            .where(
                self.model.external_id == external_id,
                self.model.data_source_id.in_(source_ids_query.scalar_subquery()),
            )
            .returning(self.model.data_source_id, self.model.category)
        ).all()
        if deleted:
            providers = {
                source_id: provider
                for source_id, provider in db_session.execute(
                    select(DataSource.id, DataSource.provider).where(
                        DataSource.id.in_({row.data_source_id for row in deleted})
                    )
                )
            }
            data_type_coverage_repository.refresh_events(
                db_session, [(user_id, providers[row.data_source_id], row.category) for row in deleted]
            )
        db_session.commit()
        return len(deleted)

    def _refresh_by_external_id(
        self,
        db_session: DbSession,
        data_source_id: UUID,
        provider: ProviderName,
        creator: EventRecordCreate,
        creation: EventRecord,
    ) -> EventRecord | None:
        """Bring the stored copy of a re-fetched record up to date with the provider's revision of it.

        The window is part of a record's identity, so a revised window (a trimmed workout) would otherwise
        add a second record. Returns None when there is no single stored copy or the new window is taken.
        """
        if creation.external_id is None or creation.category == EventCategory.MEAL:
            return None
        matches = (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id == data_source_id,
                self.model.category == creation.category,
                self.model.external_id == creation.external_id,
            )
            .limit(2)
            .all()
        )
        if len(matches) != 1:
            return None
        existing = matches[0]
        changes = {
            field: value
            for field in _REFRESHED_FIELDS
            if (value := getattr(creation, field)) is not None and getattr(existing, field) != value
        }
        if not changes:
            return existing
        old_days = local_days(data_source_id, existing.start_datetime, existing.end_datetime, existing.zone_offset)
        window_changed = "start_datetime" in changes or "end_datetime" in changes
        for field, value in changes.items():
            setattr(existing, field, value)
        try:
            if window_changed:
                # Coverage only widens on write; a trimmed window must be recomputed from the
                # records left or it keeps claiming days the revision removed.
                db_session.flush()
                data_type_coverage_repository.refresh_events(
                    db_session, [(creator.user_id, provider.value, creator.category.value)]
                )
            self._record_coverage(db_session, [(creator, provider, data_source_id)])
            mark_dirty_days(
                db_session,
                [
                    *old_days,
                    *local_days(data_source_id, existing.start_datetime, existing.end_datetime, existing.zone_offset),
                ],
            )
            db_session.commit()
        except IntegrityError:
            db_session.rollback()
            return None
        db_session.refresh(existing)
        return existing

    def create(self, db_session: DbSession, creator: EventRecordCreate) -> EventRecord:
        if creator.source == "coros":  # fork-provider: coros
            with waiting_for_syncs(db_session):  # fork-provider: coros
                self.data_source_repo.lock_users(db_session, ProviderName.COROS, {creator.user_id})
        if existing := self._fetch_by_external_id(db_session, [creator]).get(creator.id):
            record = self._refresh_from(db_session, existing, creator)
            db_session.commit()
            if record is None:
                # Like an insert that conflicts, the record holding those times stands for the delivery
                record = self._fetch_existing(
                    db_session, existing.data_source_id, creator.start_datetime, creator.end_datetime
                )
            return record or existing
        data_source_id, provider, creation = self._build_creation(db_session, creator)
        if refreshed := self._refresh_by_external_id(db_session, data_source_id, provider, creator, creation):
            return refreshed
        try:
            db_session.add(creation)
            self._record_coverage(db_session, [(creator, provider, data_source_id)])
            mark_dirty_days(
                db_session,
                local_days(data_source_id, creator.start_datetime, creator.end_datetime, creator.zone_offset),
            )
            db_session.commit()
            db_session.refresh(creation)
            return creation
        except IntegrityError:
            db_session.rollback()
            if existing := self._fetch_by_external_id(db_session, [creator]).get(creator.id) or self._fetch_existing(
                db_session, data_source_id, creation.start_datetime, creation.end_datetime
            ):
                return existing
            raise

    def create_and_flush(self, db_session: DbSession, creator: EventRecordCreate) -> EventRecord:
        """Like create() but flushes instead of committing; caller is responsible for the commit.

        Uses a savepoint for IntegrityError handling so a conflict rolls back only
        the INSERT and leaves the outer transaction intact.
        """
        data_source_id, provider, creation = self._build_creation(db_session, creator)
        nested = db_session.begin_nested()
        try:
            db_session.add(creation)
            db_session.flush()
            nested.commit()
        except IntegrityError:
            nested.rollback()
            if existing := self._fetch_existing(
                db_session, data_source_id, creation.start_datetime, creation.end_datetime
            ):
                return existing
            raise
        self._record_coverage(db_session, [(creator, provider, data_source_id)])
        mark_dirty_days(
            db_session, local_days(data_source_id, creator.start_datetime, creator.end_datetime, creator.zone_offset)
        )
        return creation

    def _resolve_values(self, db_session: DbSession, creators: list[EventRecordCreate]) -> list[dict]:
        """Resolve data sources in batch and build event_record row values."""
        identity_to_source_id = self.data_source_repo.resolve_creators(db_session, creators)

        values_list = []
        for creator in creators:
            source_id = identity_to_source_id.get(DataSourceIdentity.of(creator))

            if not source_id:
                continue

            values_list.append(
                {
                    "id": creator.id,
                    "external_id": creator.external_id,
                    "data_source_id": source_id,
                    "category": creator.category,
                    "type": creator.type,
                    "source_name": creator.source_name,
                    "duration_seconds": creator.duration_seconds,
                    "start_datetime": creator.start_datetime,
                    "end_datetime": creator.end_datetime,
                    "zone_offset": creator.zone_offset,
                }
            )
        return values_list

    def bulk_create(
        self,
        db_session: DbSession,
        creators: list[EventRecordCreate],
    ) -> dict[UUID, UUID]:
        """Insert time-keyed records, skipping existing ones. EXTERNAL_ID_KEYED_CATEGORIES go through
        bulk_upsert_by_external_id.

        Returns creator id -> stored record id, for the records inserted and the ones matched on external_id.
        """
        if not creators:
            return {}

        # Several deliveries of one workout or sleep in a batch: the last stands for all, the earlier ones map to it
        latest = {key: creator.id for creator in creators if (key := self._external_key(creator))}
        copies = {
            creator.id: latest[key]
            for creator in creators
            if (key := self._external_key(creator)) and latest[key] != creator.id
        }
        creators = [creator for creator in creators if creator.id not in copies]

        # Records already stored under their external_id take the newest delivery instead of inserting
        creators_by_id = {creator.id: creator for creator in creators}
        refreshed = {
            creator_id: self._refresh_from(db_session, record, creators_by_id[creator_id])
            for creator_id, record in self._fetch_by_external_id(db_session, creators).items()
        }
        stored = {creator_id: record.id for creator_id, record in refreshed.items() if record is not None}
        values_list = self._resolve_values(db_session, [c for c in creators if c.id not in refreshed])

        # Batch insert with ON CONFLICT DO NOTHING
        # Chunk to stay under PostgreSQL's 65535 parameter limit (10 params/row → max ~6553 rows)
        chunk_size = 6_500
        inserted_ids: set[UUID] = set()
        for i in range(0, len(values_list), chunk_size):
            chunk = values_list[i : i + chunk_size]
            stmt = (
                insert(self.model)
                .values(chunk)
                .on_conflict_do_nothing(
                    index_elements=["data_source_id", "start_datetime", "end_datetime"],
                    index_where=text(TIME_KEYED_WHERE),
                )
            )
            result = db_session.execute(stmt.returning(self.model.id))
            inserted_ids.update(row[0] for row in result.fetchall())

        source_ids = {values["id"]: values["data_source_id"] for values in values_list}
        self._record_coverage(
            db_session,
            [(c, self.data_source_repo.provider_of(c), source_ids[c.id]) for c in creators if c.id in inserted_ids],
        )
        mark_dirty_days(
            db_session,
            (
                day
                for values in values_list
                if values["id"] in inserted_ids
                for day in local_days(
                    values["data_source_id"], values["start_datetime"], values["end_datetime"], values["zone_offset"]
                )
            ),
        )
        # NOTE: Caller should commit - allows batching multiple operations

        stored |= {record_id: record_id for record_id in inserted_ids}
        return stored | {copy: stored[last] for copy, last in copies.items() if last in stored}

    def _record_coverage(
        self, db_session: DbSession, records: list[tuple[EventRecordCreate, ProviderName, UUID]]
    ) -> None:
        """Widen what we hold per event category, in the caller's transaction. Fork: not for a source detached
        since it was resolved, whose records are being purged."""
        attached = self.data_source_repo.attached_sources(db_session, {source_id for _, _, source_id in records})
        data_type_coverage_repository.record(
            db_session,
            (
                CoverageSpan(
                    user_id=creator.user_id,
                    provider=provider.value,
                    data_type=creator.category,
                    kind=DataTypeKind.EVENT,
                    start=creator.start_datetime,
                    end=creator.end_datetime,
                )
                for creator, provider, source_id in records
                if creator.category and source_id in attached
            ),
        )

    def bulk_upsert_by_external_id(
        self,
        db_session: DbSession,
        creators: list[EventRecordCreate],
    ) -> dict[UUID, tuple[UUID, bool]]:
        """Insert or update records of EXTERNAL_ID_KEYED_CATEGORIES by (data source, external_id).

        Returns {creator id: (record id, is_inserted)}.
        """
        values_by_key: dict[tuple[UUID, str], tuple[EventRecordCreate, dict]] = {}
        resolved = self._resolve_values(db_session, [c for c in creators if c.external_id])
        creators_by_id = {c.id: c for c in creators}
        for values in resolved:
            values_by_key[(values["data_source_id"], values["external_id"])] = (creators_by_id[values["id"]], values)
        if not values_by_key:
            return {}

        result: dict[UUID, tuple[UUID, bool]] = {}
        entries = list(values_by_key.values())
        chunk_size = 6_500
        for i in range(0, len(entries), chunk_size):
            chunk = entries[i : i + chunk_size]
            stmt = insert(self.model).values([values for _, values in chunk])
            stmt = stmt.on_conflict_do_update(
                index_elements=["data_source_id", "external_id"],
                index_where=text(EXTERNAL_ID_KEYED_WHERE),
                set_={
                    column: stmt.excluded[column]
                    for column in (
                        "type",
                        "source_name",
                        "duration_seconds",
                        "start_datetime",
                        "end_datetime",
                        "zone_offset",
                    )
                },
            ).returning(
                self.model.id,
                self.model.data_source_id,
                self.model.external_id,
                literal_column("xmax = 0").label("is_inserted"),
            )
            stored = {
                (row.data_source_id, row.external_id): (row.id, row.is_inserted)
                for row in db_session.execute(stmt).fetchall()
            }
            for creator, values in chunk:
                result[creator.id] = stored[(values["data_source_id"], values["external_id"])]
        db_session.flush()
        self._record_coverage(
            db_session,
            [
                (creator, self.data_source_repo.provider_of(creator), values["data_source_id"])
                for creator, values in entries
            ],
        )
        return result

    def get_record_with_details(
        self,
        db_session: DbSession,
        record_id: UUID,
        category: EventCategory,
    ) -> EventRecord | None:
        return (
            db_session.query(EventRecord)
            .options(*[selectinload(r) for r in EventRecord.detail_relationship(category)])
            .filter(EventRecord.id == record_id, EventRecord.category == category)
            .first()
        )

    @staticmethod
    def _record_filters(
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> list[ColumnElement[bool]]:
        """The WHERE clause a record listing applies, shared so a total counts the same records."""
        filters: list[ColumnElement[bool]] = [DataSource.user_id == user_id]

        # Optional allow-list of record ids as a subquery (e.g. priority-deduplicated
        # sleep sessions). Inlined as `id IN (<subquery>)` before count/cursor/limit so
        # pagination operates on the restricted set in a single statement.
        if restrict_to_record_ids is not None:
            filters.append(EventRecord.id.in_(restrict_to_record_ids))

        if query_params.category:
            filters.append(EventRecord.category == query_params.category)

        if query_params.record_type:
            filters.append(EventRecord.type.ilike(f"%{query_params.record_type}%"))

        if query_params.workout_type:
            filters.append(EventRecord.type == query_params.workout_type)

        if query_params.reproductive_health_type:
            filters.append(EventRecord.type == query_params.reproductive_health_type)

        if query_params.source_name:
            filters.append(EventRecord.source_name.ilike(f"%{query_params.source_name}%"))

        if query_params.is_nap is not None:
            filters.append(_nap_condition(query_params.is_nap))

        filters.extend(source_filter_conditions(query_params, EventRecord.data_source_id))

        if query_params.overlapping:
            # An entry ending at start_datetime is outside, unless it is a single moment there
            if query_params.start_datetime:
                filters.append(
                    or_(
                        EventRecord.end_datetime > query_params.start_datetime,
                        EventRecord.start_datetime == query_params.start_datetime,
                    )
                )
            if query_params.end_datetime:
                filters.append(EventRecord.start_datetime < query_params.end_datetime)
        else:
            if query_params.start_datetime:
                filters.append(EventRecord.start_datetime >= query_params.start_datetime)
            if query_params.end_datetime:
                filters.append(EventRecord.end_datetime < query_params.end_datetime)

        if query_params.min_duration is not None:
            filters.append(EventRecord.duration_seconds >= query_params.min_duration)

        if query_params.max_duration is not None:
            filters.append(EventRecord.duration_seconds <= query_params.max_duration)
        return filters

    def get_records_with_filters(
        self,
        db_session: DbSession,
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> tuple[list[tuple[EventRecord, DataSource]], int]:
        query: Query = (
            db_session.query(EventRecord, DataSource)
            .join(
                DataSource,
                EventRecord.data_source_id == DataSource.id,
            )
            .options(*[selectinload(r) for r in EventRecord.detail_relationship(query_params.category)])
        )

        filters = self._record_filters(query_params, user_id, restrict_to_record_ids)

        if filters:
            query = query.filter(and_(*filters))

        # Determine sort column and direction
        sort_by = query_params.sort_by or "start_datetime"
        sort_column = getattr(EventRecord, sort_by)
        is_asc = query_params.sort_order == "asc"

        # Calculate total count BEFORE applying cursor filters
        # This gives us the total matching records (after all other filters)
        total_count = query.count()

        # Cursor pagination (keyset)
        if query_params.cursor:
            cursor_ts, cursor_id, direction = decode_cursor(query_params.cursor)

            if direction == "prev":
                # Backward pagination: get items BEFORE cursor
                if sort_by == "start_datetime":
                    comparison = (
                        tuple_(EventRecord.start_datetime, EventRecord.id) < (cursor_ts, cursor_id)
                        if is_asc
                        else tuple_(EventRecord.start_datetime, EventRecord.id) > (cursor_ts, cursor_id)
                    )
                    query = query.filter(comparison)
                else:
                    query = query.filter(EventRecord.id < cursor_id if is_asc else EventRecord.id > cursor_id)

                # Reverse sort order for backward pagination
                if is_asc:
                    query = query.order_by(sort_column.desc(), EventRecord.id.desc())
                else:
                    query = query.order_by(sort_column.asc(), EventRecord.id.asc())

                # Limit + 1 to check for previous page
                limit = query_params.limit or 20
                results = query.limit(limit + 1).all()
                # Reverse to get correct order
                return list(reversed(results)), total_count

            # Forward pagination: get items AFTER cursor
            if sort_by == "start_datetime":
                comparison = (
                    tuple_(EventRecord.start_datetime, EventRecord.id) > (cursor_ts, cursor_id)
                    if is_asc
                    else tuple_(EventRecord.start_datetime, EventRecord.id) < (cursor_ts, cursor_id)
                )
                query = query.filter(comparison)
            else:
                query = query.filter(EventRecord.id > cursor_id if is_asc else EventRecord.id < cursor_id)

        # Apply ordering (ID as secondary sort for deterministic pagination)
        if is_asc:
            query = query.order_by(sort_column.asc(), EventRecord.id.asc())
        else:
            query = query.order_by(sort_column.desc(), EventRecord.id.desc())

        # Limit + 1 to check for next page (cursor pagination)
        limit = query_params.limit or 20

        # When using cursor, we don't use offset (keyset pagination)
        if not query_params.cursor and query_params.offset:
            query = query.offset(query_params.offset)

        return query.limit(limit + 1).all(), total_count  # ty:ignore[invalid-explicit-return]

    def get_workout_totals(
        self,
        db_session: DbSession,
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> tuple[int, int, Decimal | None, Decimal | None]:
        """Count, duration, energy and distance of the matching workouts, in one aggregate."""
        filters = self._record_filters(
            query_params.model_copy(update={"category": EventCategory.WORKOUT}), user_id, restrict_to_record_ids
        )
        row = (
            db_session.query(
                func.count(EventRecord.id),
                func.coalesce(func.sum(EventRecord.duration_seconds), 0),
                func.sum(workout_energy()),
                func.sum(_session_sum(SeriesType.distance)),
            )
            .select_from(EventRecord)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(WorkoutDetails, WorkoutDetails.record_id == EventRecord.id)
            .filter(and_(*filters))
            .one()
        )
        return int(row[0]), int(row[1] or 0), row[2], row[3]

    def get_workout_statistics(
        self, db_session: DbSession, record_ids: list[UUID]
    ) -> dict[UUID, dict[str, Decimal | None]]:
        """Per workout, every workout_details statistic from event_record_aggregate (the provider's, else ours),
        plus ``provider_energy`` in the provider's declared series, ``own_energy`` from the workout's samples and
        ``average_met``, the workout's physical_effort average."""
        if not record_ids:
            return {}
        # Only the series a statistic is read from: a workout's speed, power or elevation stream is not.
        needed = {get_series_type_id(series_type) for series_type, _ in WORKOUT_DETAIL_STATS.values()} | {
            get_series_type_id(SeriesType.total_energy),
            get_series_type_id(SeriesType.active_energy),
            get_series_type_id(SeriesType.physical_effort),
        }
        rows = db_session.query(EventRecordAggregate).filter(
            EventRecordAggregate.record_id.in_(record_ids), EventRecordAggregate.series_type_definition_id.in_(needed)
        )
        values: dict[ComputedBy, dict[tuple[UUID, int, str], Decimal]] = {origin: {} for origin in ComputedBy}
        for row in rows:
            for stat in ("sum", "avg", "min", "max", "last"):
                if (value := getattr(row, stat)) is not None:
                    values[row.computed_by][(row.record_id, row.series_type_definition_id, stat)] = value
        provider, own = values[ComputedBy.PROVIDER], values[ComputedBy.OPEN_WEARABLES]

        def pick(source: dict, record_id: UUID, series_type: SeriesType, stat: str) -> Decimal | None:
            return source.get((record_id, get_series_type_id(series_type), stat))

        statistics: dict[UUID, dict[str, Decimal | None]] = {}
        for record_id in record_ids:
            workout = {
                column: _first(pick(provider, record_id, series_type, stat), pick(own, record_id, series_type, stat))
                for column, (series_type, stat) in WORKOUT_DETAIL_STATS.items()
            }
            workout["provider_energy"] = _first(
                pick(provider, record_id, SeriesType.total_energy, "sum"),
                pick(provider, record_id, SeriesType.active_energy, "sum"),
            )
            workout["own_energy"] = pick(own, record_id, SeriesType.active_energy, "sum")
            workout["average_met"] = _first(
                pick(provider, record_id, SeriesType.physical_effort, "avg"),
                pick(own, record_id, SeriesType.physical_effort, "avg"),
            )
            statistics[record_id] = workout
        return statistics

    def get_sleep_totals(
        self,
        db_session: DbSession,
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> tuple[int, int, int, int, Decimal | None]:
        """Sessions, naps, asleep and in-bed seconds, and mean efficiency, in one aggregate."""
        filters = self._record_filters(
            query_params.model_copy(update={"category": EventCategory.SLEEP}), user_id, restrict_to_record_ids
        )
        row = (
            db_session.query(
                func.count(EventRecord.id),
                func.count(EventRecord.id).filter(SleepDetails.is_nap.is_(True)),
                func.coalesce(func.sum(SleepDetails.sleep_total_duration_minutes), 0) * 60,
                # The list falls back the same way: a span stands in for time in bed.
                func.coalesce(
                    func.sum(
                        func.coalesce(SleepDetails.sleep_time_in_bed_minutes * 60, EventRecord.duration_seconds, 0)
                    ),
                    0,
                ),
                func.avg(SleepDetails.sleep_efficiency_score),
            )
            .select_from(EventRecord)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(and_(*filters))
            .one()
        )
        return int(row[0]), int(row[1]), int(row[2]), int(row[3]), row[4]

    def winning_session_record_ids(
        self,
        db_session: DbSession,
        user_id: str,
        query_params: EventRecordQueryParams,
        ranking: SourceRanking,
    ) -> Query:
        """Unexecuted ids of the sessions no better-ranked source of the requested ones covers by the overlap share."""
        provider_rank, device_rank, _ = ranking.order_terms()
        # Not narrowed by type: a better copy labelled another type still counts.
        filters = [
            DataSource.user_id == user_id,
            EventRecord.category == query_params.category,
            *source_filter_conditions(query_params, EventRecord.data_source_id),
        ]
        if query_params.start_datetime:
            filters.append(EventRecord.end_datetime > query_params.start_datetime)
        if query_params.end_datetime:
            filters.append(EventRecord.start_datetime < query_params.end_datetime)
        sessions = (
            select(
                EventRecord.id.label("id"),
                EventRecord.data_source_id.label("source_id"),
                EventRecord.start_datetime.label("start"),
                EventRecord.end_datetime.label("end"),
                provider_rank.label("provider_rank"),
                device_rank.label("device_rank"),
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(*filters)
            .cte("sessions")
        )
        # Pairs come from a hash join on shared days instead of comparing every two sessions.
        days = select(
            sessions.c.id,
            func.generate_series(
                func.date_trunc("day", sessions.c.start),
                func.date_trunc("day", sessions.c.end),
                literal_column("interval '1 day'"),
            ).label("day"),
        ).cte("session_days")
        this_day, other_day = days.alias("this_day"), days.alias("other_day")
        pairs = (
            select(this_day.c.id.label("this_id"), other_day.c.id.label("other_id"))
            .select_from(
                this_day.join(other_day, and_(other_day.c.day == this_day.c.day, other_day.c.id != this_day.c.id))
            )
            .distinct()
            .cte("session_pairs")
        )

        this, other = sessions.alias("this"), sessions.alias("other")
        overlap = func.least(this.c.end, other.c.end) - func.greatest(this.c.start, other.c.start)
        covered = (
            select(this.c.id)
            .select_from(pairs.join(this, this.c.id == pairs.c.this_id).join(other, other.c.id == pairs.c.other_id))
            .where(
                other.c.source_id != this.c.source_id,
                tuple_(other.c.provider_rank, other.c.device_rank) < tuple_(this.c.provider_rank, this.c.device_rank),
                other.c.start < this.c.end,
                other.c.end > this.c.start,
            )
            .group_by(this.c.id, this.c.start, this.c.end, other.c.source_id)
            .having(
                func.sum(func.extract("epoch", overlap))
                >= func.extract("epoch", this.c.end - this.c.start) * settings.session_duplicate_overlap
            )
        )
        return db_session.query(sessions.c.id).filter(sessions.c.id.notin_(covered))

    def get_user_event_counts_by_provider(
        self,
        db_session: DbSession,
        user_id: str,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
    ) -> list[tuple[str, str, str | None, int]]:
        """Get event record counts for a user grouped by provider, category, and type.

        When ``start_datetime`` and/or ``end_datetime`` are provided, only events whose
        ``start_datetime`` falls in the half-open interval ``[start, end)`` are counted. When both
        are omitted, all-time counts are returned (unchanged behaviour).

        Returns list of (provider, category, type, count) tuples ordered by provider, then count descending.
        """
        query = (
            db_session.query(
                DataSource.provider,
                self.model.category,
                self.model.type,
                func.count(self.model.id).label("count"),
            )
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id)
        )
        if start_datetime is not None:
            query = query.filter(self.model.start_datetime >= start_datetime)
        if end_datetime is not None:
            query = query.filter(self.model.start_datetime < end_datetime)

        results = (
            query.group_by(DataSource.provider, self.model.category, self.model.type)
            .order_by(DataSource.provider, func.count(self.model.id).desc())
            .all()
        )
        return [(provider, category, event_type, count) for provider, category, event_type, count in results]

    def get_user_workout_timeline_counts(
        self,
        db_session: DbSession,
        user_id: str,
        bucket: TimelineBucket,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
        provider: ProviderName | None = None,
    ) -> list[tuple[str, date, int]]:
        """Workout counts for a user, bucketed by time and keyed by workout type.

        Windowed on ``start_datetime`` so a workout lands in the bucket it started in, matching
        how the data summary counts them. Returns (key, bucket_start, count) for non-empty
        buckets only.
        """
        bucket_start = utc_bucket_start(bucket, self.model.start_datetime)
        key_column = func.coalesce(self.model.type, "unknown")

        query = (
            db_session.query(key_column, bucket_start, func.count(self.model.id).label("count"))
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, self.model.category == EventCategory.WORKOUT)
        )
        if provider is not None:
            query = query.filter(DataSource.provider == provider)
        if start_datetime is not None:
            query = query.filter(self.model.start_datetime >= start_datetime)
        if end_datetime is not None:
            query = query.filter(self.model.start_datetime < end_datetime)

        rows = query.group_by(key_column, bucket_start).order_by(key_column, bucket_start).all()
        return [(workout_type, bucket_start_value, count) for workout_type, bucket_start_value, count in rows]

    def get_category_counts(self, db_session: DbSession) -> list[tuple[str, int]]:
        """Count event records grouped by category (workout, sleep, menstrual_cycle, ...).

        Cheap: ``event_record`` is a small table, so this is a quick aggregate (no big scan).
        Returns list of (category, count) tuples.
        """
        results = (
            db_session.query(self.model.category, func.count(self.model.id).label("count"))
            .group_by(self.model.category)
            .all()
        )
        return [(category, count) for category, count in results]

    def get_distinct_workout_types(self, db_session: DbSession, user_id: str) -> list[str]:
        """Workout types this user actually has, so a client can offer only those.

        Grouped rather than DISTINCT so the planner reuses ``ix_event_record_source_category``;
        rows with no type are skipped instead of surfacing as an empty option.
        """
        results = (
            db_session.query(self.model.type)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                self.model.category == EventCategory.WORKOUT,
                self.model.type.isnot(None),
            )
            .group_by(self.model.type)
            .order_by(self.model.type)
            .all()
        )
        return [workout_type for (workout_type,) in results if workout_type is not None]

    def get_sleep_stage_stats_via_json(self, db_session: DbSession, record_id: UUID) -> list[dict]:
        """
        Calculates sleep stage statistics directly from the JSONB column using SQL/JSON standard.
        Demonstrates the power of PostgreSQL 17+ JSON_TABLE for analytic queries without application-side processing.
        """
        # Using JSON_TABLE to expand the array and aggregate in SQL
        # This requires PostgreSQL 17+ (or 16 with extensions, but we target 18 per instructions)
        stmt = text("""
            SELECT
                jt.stage,
                count(*) as segment_count,
                sum(extract(epoch from (jt.end_time - jt.start_time))) as total_seconds
            FROM sleep_details sd,
            JSON_TABLE(
                sd.sleep_stages, '$[*]'
                COLUMNS (
                    stage text PATH '$.stage',
                    start_time timestamp PATH '$.start_time',
                    end_time timestamp PATH '$.end_time'
                )
            ) jt
            WHERE sd.record_id = :record_id
            GROUP BY jt.stage
        """)

        try:
            result = db_session.execute(stmt, {"record_id": record_id}).fetchall()
            return [
                {"stage": row.stage, "segment_count": row.segment_count, "total_seconds": row.total_seconds}
                for row in result
            ]
        except Exception:
            # Fallback for older PG versions or tests running on sqlite/older docker images
            return []

    def get_records_containing_stage(self, db_session: DbSession, user_id: str, stage_name: str) -> list[EventRecord]:
        """
        Finds all sleep records that contain at least one occurrence of the specified stage.
        Uses the highly efficient JSONB containment operator (@>).
        """
        # Efficient checking: SleepDetails.sleep_stages @> '[{"stage": "deep"}]'
        # SQLAlchemy expr: SleepDetails.sleep_stages.contains([{'stage': stage_name}])
        return (
            db_session.query(EventRecord)
            .join(EventRecord.sleep_detail)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                SleepDetails.sleep_stages.contains([{"stage": stage_name}]),
            )
            .order_by(EventRecord.start_datetime.desc())
            .limit(10)
            .all()
        )

    @staticmethod
    def _sleep_key(day: date, provider: str, source: str | None, model: str | None) -> tuple:
        # fork-provider: coros — session details and physiology follow the wake-date grouping.
        return day, provider, source, None if provider == ProviderName.COROS else model

    def get_sleep_summaries(
        self,
        db_session: DbSession,
        user_id: str,
        start_date: datetime,
        end_date: datetime,
        cursor: str | None,
        limit: int,
        ranking: SourceRanking,
        sort_order: str = "asc",
    ) -> list[dict]:
        """Get daily sleep summaries: per date, the aggregate of its highest-priority source.

        The source is picked before pagination, so a page holds `limit` dates however many
        sources recorded each night.

        Returns list of dicts with keys:
        - sleep_date, min_start_time, max_end_time, total_duration_minutes
        - provider, source, device_model, device_type, record_id
        - time_in_bed_minutes, efficiency_percent
        - deep_minutes, light_minutes, rem_minutes, awake_minutes
        - nap_count, nap_duration_minutes
        """
        # Helper: condition for "is NOT a nap" (main sleep)
        # is_nap can be True, False, or NULL - we treat NULL as "not a nap"
        is_main_sleep = func.coalesce(SleepDetails.is_nap, False) == False  # noqa: E712
        has_valid_efficiency = and_(
            is_main_sleep,
            SleepDetails.sleep_efficiency_score.between(0, 100),
        )

        # Local calendar date the session ended (wake-up date), the date sleep scores are shown on,
        # so chart, score and session list all key on the same date.
        local_sleep_date = cast(
            EventRecord.end_datetime + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )

        # fork-provider: coros — a watch change can split one wake date across sources.
        separate_devices = DataSource.provider.is_distinct_from(ProviderName.COROS)
        model_group = case((separate_devices, DataSource.device_model))
        type_group = case((separate_devices, DataSource.device_type))
        model = func.coalesce(DataSource.device_model, "")
        same_model = func.min(model) == func.max(model)
        # end fork-provider: coros

        # Build base aggregated query as subquery
        # Join with SleepDetails to get sleep stage data
        # Cast UUID to text for min() since PostgreSQL doesn't support min() on UUID directly
        subquery = (
            db_session.query(
                local_sleep_date.label("sleep_date"),
                # Main sleep times (exclude naps)
                func.min(case((is_main_sleep, EventRecord.start_datetime), else_=None)).label("min_start_time"),
                func.max(case((is_main_sleep, EventRecord.end_datetime), else_=None)).label("max_end_time"),
                # Main sleep duration (exclude naps) — prefer net sleep time over
                # wall-clock duration.  Oura (and some other providers) store
                # time_in_bed in duration_seconds; sleep_total_duration_minutes
                # holds the actual sleep time and should be used when available.
                func.sum(
                    case(
                        (
                            is_main_sleep,
                            func.coalesce(
                                SleepDetails.sleep_total_duration_minutes * 60,
                                EventRecord.duration_seconds,
                                0,
                            ),
                        ),
                        else_=0,
                    )
                ).label("total_duration"),
                DataSource.provider,
                DataSource.source,
                case((same_model, func.max(DataSource.device_model))).label("device_model"),  # fork-provider: coros
                case((same_model, func.max(DataSource.device_type))).label("device_type"),  # fork-provider: coros
                func.min(cast(EventRecord.id, String)).label("record_id_text"),
                func.row_number()
                .over(
                    partition_by=local_sleep_date,
                    order_by=(
                        *(func.min(term) for term in ranking.order_terms()),  # fork-provider: coros
                        func.min(cast(EventRecord.id, String)),
                    ),
                )
                .label("source_rank"),
                # Sleep details aggregations - main sleep only (minutes stored, convert to seconds later)
                func.sum(case((is_main_sleep, SleepDetails.sleep_time_in_bed_minutes), else_=None)).label(
                    "time_in_bed_minutes"
                ),
                func.sum(case((is_main_sleep, SleepDetails.sleep_deep_minutes), else_=None)).label("deep_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_light_minutes), else_=None)).label("light_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_rem_minutes), else_=None)).label("rem_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_awake_minutes), else_=None)).label("awake_minutes"),
                # Weighted average for efficiency - main sleep only (weight by duration)
                func.sum(
                    case(
                        (has_valid_efficiency, SleepDetails.sleep_efficiency_score * EventRecord.duration_seconds),
                        else_=None,
                    )
                ).label("efficiency_weighted_sum"),
                func.sum(
                    case(
                        (
                            has_valid_efficiency,
                            EventRecord.duration_seconds,
                        ),
                        else_=0,
                    )
                ).label("efficiency_duration_sum"),
                # Nap aggregations
                func.sum(
                    cast(SleepDetails.is_nap == True, Integer)  # noqa: E712
                ).label("nap_count"),
                func.sum(
                    case((SleepDetails.is_nap == True, EventRecord.duration_seconds), else_=0)  # noqa: E712
                ).label("nap_duration"),
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                EventRecord.end_datetime >= start_date - timedelta(days=1),
                local_sleep_date >= cast(start_date, Date),
                local_sleep_date < cast(end_date, Date),
            )
            .group_by(
                local_sleep_date,
                DataSource.provider,
                DataSource.source,
                model_group,  # fork-provider: coros
                type_group,  # fork-provider: coros
            )
        ).subquery()

        # Build main query from subquery, casting record_id back to UUID
        record_id_col = cast(subquery.c.record_id_text, SQL_UUID).label("record_id")
        query = db_session.query(
            subquery.c.sleep_date,
            subquery.c.min_start_time,
            subquery.c.max_end_time,
            subquery.c.total_duration,
            subquery.c.provider,
            subquery.c.source,
            subquery.c.device_model,
            subquery.c.device_type,
            record_id_col,
            subquery.c.time_in_bed_minutes,
            subquery.c.deep_minutes,
            subquery.c.light_minutes,
            subquery.c.rem_minutes,
            subquery.c.awake_minutes,
            subquery.c.efficiency_weighted_sum,
            subquery.c.efficiency_duration_sum,
            subquery.c.nap_count,
            subquery.c.nap_duration,
        )
        query = query.filter(subquery.c.source_rank == 1)

        # Handle cursor pagination
        is_asc = sort_order == "asc"
        if cursor:
            cursor_ts, cursor_id, direction = decode_cursor(cursor)
            cursor_date = cursor_ts.date()

            if direction == "prev":
                # Backward pagination: get items BEFORE cursor (in sort order)
                comparison = (
                    tuple_(subquery.c.sleep_date, record_id_col) < (cursor_date, cursor_id)
                    if is_asc
                    else tuple_(subquery.c.sleep_date, record_id_col) > (cursor_date, cursor_id)
                )
                # Reverse sort order for backward pagination
                backward_order = desc if is_asc else asc
                query = query.filter(comparison).order_by(
                    backward_order(subquery.c.sleep_date), backward_order(record_id_col)
                )
            else:
                # Forward pagination: get items AFTER cursor (in sort order)
                comparison = (
                    tuple_(subquery.c.sleep_date, record_id_col) > (cursor_date, cursor_id)
                    if is_asc
                    else tuple_(subquery.c.sleep_date, record_id_col) < (cursor_date, cursor_id)
                )
                order = asc if is_asc else desc
                query = query.filter(comparison).order_by(order(subquery.c.sleep_date), order(record_id_col))
        else:
            # No cursor: first page in requested sort order
            order = asc if is_asc else desc
            query = query.order_by(order(subquery.c.sleep_date), order(record_id_col))

        # Limit + 1 to check for has_more
        results = query.limit(limit + 1).all()

        # Transform results to dict format
        summaries: list[dict] = []  # fork-provider: coros
        overlapping = self._overlapping_sleep(
            db_session, user_id, local_sleep_date, [row.sleep_date for row in results[:limit]], self._summary_group
        )
        for row in self._count_overlaps_once(results, overlapping, self._summary_group):
            # Calculate weighted average efficiency
            efficiency_percent = None
            if row.efficiency_duration_sum and row.efficiency_duration_sum > 0:
                efficiency_percent = float(row.efficiency_weighted_sum) / float(row.efficiency_duration_sum)

            summaries.append(
                {
                    "sleep_date": row.sleep_date,
                    "min_start_time": row.min_start_time,
                    "max_end_time": row.max_end_time,
                    "total_duration_minutes": sleep_seconds_to_minutes(int(row.total_duration or 0)),
                    "provider": row.provider,
                    "source": row.source,
                    "device_model": row.device_model,
                    "device_type": row.device_type,
                    "record_id": row.record_id,
                    "time_in_bed_minutes": int(row.time_in_bed_minutes)
                    if row.time_in_bed_minutes is not None
                    else None,
                    "deep_minutes": int(row.deep_minutes) if row.deep_minutes is not None else None,
                    "light_minutes": int(row.light_minutes) if row.light_minutes is not None else None,
                    "rem_minutes": int(row.rem_minutes) if row.rem_minutes is not None else None,
                    "awake_minutes": int(row.awake_minutes) if row.awake_minutes is not None else None,
                    "efficiency_percent": efficiency_percent,
                    # Nap tracking
                    "nap_count": int(row.nap_count) if row.nap_count is not None else None,
                    "nap_duration_minutes": sleep_seconds_to_minutes(row.nap_duration),
                }
            )

        # Attach per-session breakdown (individual sleep/nap records) for each summary,
        # keyed by the same (date, provider, source, device_model) grouping identity.
        # Only the page's nights, not the one read to tell whether there is more.
        nights = [row.sleep_date for row in results[:limit]]
        sessions_by_key, main_sleeps_by_key = (
            self._get_sleep_sessions(db_session, user_id, min(nights), max(nights)) if nights else ({}, {})
        )
        shares = {
            sleep.record_id: share
            for row in results
            for is_nap in (False, True)
            for sleep, share in overlapping.get((self._summary_group(row), is_nap), [])
        }
        sessions_by_key, main_sleeps_by_key = self._counted_sessions(sessions_by_key, main_sleeps_by_key, shares)
        # Aggregates and stage timelines only for the page's main sleeps: one source per night, no naps.
        page_keys = {  # fork-provider: coros
            self._sleep_key(s["sleep_date"], s["provider"], s["source"], s["device_model"]) for s in summaries
        }
        page_sleeps = {key: sleeps for key, sleeps in main_sleeps_by_key.items() if key in page_keys}
        physiology = self._sleep_physiology(db_session, page_sleeps)
        stages = self._sleep_stages(
            db_session, [record_id for sleeps in page_sleeps.values() for record_id, _ in sleeps]
        )
        for summary in summaries:
            key = self._sleep_key(  # fork-provider: coros
                summary["sleep_date"],
                summary["provider"],
                summary["source"],
                summary["device_model"],
            )
            summary["sessions"] = [
                {**session, "sleep_stages": stages.get(session["record_id"])}
                for session in sessions_by_key.get(key, [])
            ]
            summary.update(physiology.get(key, dict.fromkeys(_SLEEP_PHYSIOLOGY)))

        return summaries

    def _get_sleep_sessions(
        self,
        db_session: DbSession,
        user_id: str,
        first_night: date,
        last_night: date,
    ) -> tuple[dict[tuple, list[dict]], dict[tuple, list[tuple[UUID, int]]]]:
        """Get individual sleep/nap sessions keyed by (sleep_date, provider, source, device_model),
        and per key the main sleeps' record ids with their durations.

        Covers the nights first_night to last_night, inclusive. Mirrors the grouping identity of
        ``get_sleep_summaries`` but returns one entry per underlying EventRecord instead of collapsing
        them. Per-session duration prefers net sleep time (SleepDetails.sleep_total_duration_minutes)
        and falls back to wall-clock duration, matching the aggregate duration logic. Sessions are
        sorted by start time.
        """
        local_sleep_date = cast(
            EventRecord.end_datetime + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )
        is_nap_expr = func.coalesce(SleepDetails.is_nap, False)
        duration_seconds = case(
            (is_nap_expr, EventRecord.duration_seconds),
            else_=func.coalesce(
                SleepDetails.sleep_total_duration_minutes * 60,
                EventRecord.duration_seconds,
                0,
            ),
        )

        rows = (
            db_session.query(
                local_sleep_date.label("sleep_date"),
                EventRecord.id.label("record_id"),
                EventRecord.start_datetime.label("start_time"),
                EventRecord.end_datetime.label("end_time"),
                EventRecord.zone_offset.label("zone_offset"),
                duration_seconds.label("duration_seconds"),
                SleepDetails.sleep_latency_seconds.label("sleep_latency_seconds"),
                func.coalesce(SleepDetails.is_nap, False).label("is_nap"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                EventRecord.end_datetime >= utc_midnight(first_night) - timedelta(days=1),
                local_sleep_date.between(first_night, last_night),
            )
            .order_by(local_sleep_date.asc(), EventRecord.start_datetime.asc())
            .all()
        )

        sessions_by_key: dict[tuple, list[dict]] = {}
        main_sleeps_by_key: dict[tuple, list[tuple[UUID, int]]] = {}
        for row in rows:
            key = self._sleep_key(row.sleep_date, row.provider, row.source, row.device_model)  # fork-provider: coros
            if not row.is_nap:
                main_sleeps_by_key.setdefault(key, []).append((row.record_id, int(row.duration_seconds or 0)))
            sessions_by_key.setdefault(key, []).append(
                {
                    "record_id": row.record_id,
                    "start_time": row.start_time,
                    "end_time": row.end_time,
                    "zone_offset": row.zone_offset,
                    "duration_minutes": sleep_seconds_to_minutes(row.duration_seconds),
                    "sleep_latency_seconds": row.sleep_latency_seconds,
                    "is_nap": bool(row.is_nap),
                }
            )
        return sessions_by_key, main_sleeps_by_key

    @staticmethod
    def _summary_group(row: Any) -> tuple:
        """The group ``get_sleep_summaries`` adds a session up in, for a session as for a group's row."""
        if row.provider == ProviderName.COROS:  # fork-provider: coros — one group whatever the watch
            return row.sleep_date, row.provider, row.source, None, None  # fork-provider: coros
        return row.sleep_date, row.provider, row.source, row.device_model, row.device_type

    @staticmethod
    def _overlapping_sleep(
        db_session: DbSession,
        user_id: str,
        sleep_date: ColumnElement,
        nights: list[date],
        group_of: Callable[[Any], tuple],
    ) -> dict[tuple[tuple, bool], list[tuple[Any, Fraction]]]:
        """The sessions of each group holding some that overlap, with the share each counts for.

        Keyed by the group and whether they are its naps: a nap is never compared with a main sleep. Only
        overlapping ones are returned, so a night without any keeps the sums the database made.
        """
        if not nights:
            return {}
        first, last = min(nights), max(nights)
        is_nap = func.coalesce(SleepDetails.is_nap, False)
        rows = (
            db_session.query(
                sleep_date.label("sleep_date"),
                EventRecord.id.label("record_id"),
                EventRecord.start_datetime,
                EventRecord.end_datetime,
                EventRecord.created_at,
                EventRecord.duration_seconds,
                case(
                    (is_nap, func.coalesce(EventRecord.duration_seconds, 0)),
                    else_=func.coalesce(
                        SleepDetails.sleep_total_duration_minutes * 60, EventRecord.duration_seconds, 0
                    ),
                ).label("asleep_seconds"),
                is_nap.label("is_nap"),
                SleepDetails.sleep_time_in_bed_minutes,
                SleepDetails.sleep_deep_minutes,
                SleepDetails.sleep_light_minutes,
                SleepDetails.sleep_rem_minutes,
                SleepDetails.sleep_awake_minutes,
                SleepDetails.sleep_efficiency_score,
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                EventRecord.end_datetime >= utc_midnight(first) - timedelta(days=1),
                EventRecord.end_datetime < utc_midnight(last) + timedelta(days=2),
                sleep_date.between(first, last),
            )
        )
        groups: dict[tuple[tuple, bool], list[Any]] = defaultdict(list)
        for row in rows:
            groups[(group_of(row), row.is_nap)].append(row)

        overlapping: dict[tuple[tuple, bool], list[tuple[Any, Fraction]]] = {}
        for key, sleeps in groups.items():
            if len(sleeps) < 2:
                continue
            shares = counted_shares(
                SleepSpan(s.record_id, s.start_datetime, s.end_datetime, s.asleep_seconds, s.created_at) for s in sleeps
            )
            if any(share < 1 for share in shares.values()):
                overlapping[key] = [(sleep, shares[sleep.record_id]) for sleep in sleeps]
        return overlapping

    @staticmethod
    def _efficiency_sums(
        sleeps: list[tuple[Any, Fraction]], valid: Callable[[Decimal], bool] = lambda _: True
    ) -> tuple[Fraction, Fraction]:
        """Efficiency times counted length, and the counted length, over the sessions reporting a valid one."""
        rated = [
            (Fraction(sleep.sleep_efficiency_score), sleep.duration_seconds * share)
            for sleep, share in sleeps
            if sleep.duration_seconds is not None
            and sleep.sleep_efficiency_score is not None
            and valid(sleep.sleep_efficiency_score)
        ]
        return sum((score * length for score, length in rated), Fraction(0)), sum((w for _, w in rated), Fraction(0))

    @staticmethod
    def _count_overlaps_once(
        rows: list[Any],
        overlapping: dict[tuple[tuple, bool], list[tuple[Any, Fraction]]],
        group_of: Callable[[Any], tuple],
    ) -> list[Any]:
        """The summary rows, those with overlapping sessions with their sums weighted by what each counts for."""
        counted = []
        for row in rows:
            changes: dict[str, Any] = {}
            if mains := overlapping.get((group_of(row), False)):
                weighted, weight = EventRecordRepository._efficiency_sums(mains, lambda score: 0 <= score <= 100)
                changes = {
                    # Exact: rounded to a second here, it could round up again to the minute
                    "total_duration": weighted_sum((s.asleep_seconds, share) for s, share in mains),
                    "time_in_bed_minutes": weighted_total((s.sleep_time_in_bed_minutes, share) for s, share in mains),
                    "deep_minutes": weighted_total((s.sleep_deep_minutes, share) for s, share in mains),
                    "light_minutes": weighted_total((s.sleep_light_minutes, share) for s, share in mains),
                    "rem_minutes": weighted_total((s.sleep_rem_minutes, share) for s, share in mains),
                    "awake_minutes": weighted_total((s.sleep_awake_minutes, share) for s, share in mains),
                    "efficiency_weighted_sum": weighted,
                    "efficiency_duration_sum": weight,
                }
            if naps := overlapping.get((group_of(row), True)):
                changes["nap_count"] = sum(share > 0 for _, share in naps)
                changes["nap_duration"] = weighted_sum((s.duration_seconds, share) for s, share in naps) or 0
            counted.append(SimpleNamespace(**{**row._mapping, **changes}) if changes else row)
        return counted

    @staticmethod
    def _counted_sessions(
        sessions_by_key: dict[tuple, list[dict]],
        main_sleeps_by_key: dict[tuple, list[tuple[UUID, int]]],
        shares: dict[UUID, Fraction],
    ) -> tuple[dict[tuple, list[dict]], dict[tuple, list[tuple[UUID, int]]]]:
        """Without the sessions that count for nothing, and with the main sleeps' counted durations."""
        if not shares:
            return sessions_by_key, main_sleeps_by_key
        sessions = {
            key: [session for session in group if shares.get(session["record_id"], 1) > 0]
            for key, group in sessions_by_key.items()
        }
        main_sleeps = {
            key: [
                (record_id, weighted_total([(seconds, shares.get(record_id, Fraction(1)))]) or 0)
                for record_id, seconds in group
                if shares.get(record_id, 1) > 0
            ]
            for key, group in main_sleeps_by_key.items()
        }
        return sessions, main_sleeps

    @staticmethod
    def _sleep_stages(db_session: DbSession, record_ids: list[UUID]) -> dict[UUID, list[dict] | None]:
        """The stage timelines of these sleep records, by record id."""
        if not record_ids:
            return {}
        rows = db_session.query(SleepDetails.record_id, SleepDetails.sleep_stages).filter(
            SleepDetails.record_id.in_(record_ids)
        )
        return {record_id: stages for record_id, stages in rows}

    @staticmethod
    def sleep_values_by_day(
        db_session: DbSession, user_id: str, type_id: int, start_dt: datetime, end_dt: datetime
    ) -> dict[date, float]:
        """A series' value on each of the user's main sleeps that overlap [start_dt, end_dt), by the UTC date
        the sleep ended: the provider's row where it sent one, else ours rolled up from the sleep's samples."""
        rows = (
            db_session.query(EventRecord.end_datetime, EventRecordAggregate.avg)
            .join(EventRecordAggregate, EventRecordAggregate.record_id == EventRecord.id)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                _nap_condition(False),
                EventRecord.end_datetime >= start_dt,
                EventRecord.start_datetime < end_dt,
                EventRecordAggregate.series_type_definition_id == type_id,
                EventRecordAggregate.avg.isnot(None),
            )
            # Ours first, so a provider's row for the same date overwrites it whichever sleep ended later.
            .order_by(EventRecordAggregate.computed_by == ComputedBy.PROVIDER, EventRecord.end_datetime)
        )
        return {end.astimezone(timezone.utc).date(): float(avg) for end, avg in rows if avg is not None}

    @staticmethod
    def night_values(
        db_session: DbSession, user_id: str, type_ids: list[int], first_day: date, last_day: date
    ) -> dict[tuple[UUID, int, date], float]:
        """Each main sleep's value of these series, keyed by its source, series and the local day it ended on
        (the morning it scores): the provider's where it sent one, else ours."""
        local_end = cast(
            func.timezone("UTC", EventRecord.end_datetime)
            + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date(),
        )
        rows = (
            db_session.query(
                EventRecord.data_source_id,
                EventRecordAggregate.series_type_definition_id,
                local_end,
                EventRecordAggregate.avg,
            )
            .join(EventRecordAggregate, EventRecordAggregate.record_id == EventRecord.id)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                _nap_condition(False),
                # A day either side of the range in UTC, so an offset cannot push a night out; the local day decides.
                EventRecord.end_datetime >= utc_midnight(first_day) - timedelta(days=1),
                EventRecord.end_datetime < utc_midnight(last_day) + timedelta(days=2),
                local_end >= first_day,
                local_end <= last_day,
                EventRecordAggregate.series_type_definition_id.in_(type_ids),
                EventRecordAggregate.avg.isnot(None),
            )
            # Ours first, so the provider's row for the same night overwrites it.
            .order_by(EventRecordAggregate.computed_by == ComputedBy.PROVIDER, EventRecord.end_datetime)
        )
        return {(source_id, type_id, day): float(avg) for source_id, type_id, day, avg in rows if avg is not None}

    @staticmethod
    def daily_sleep_totals(db_session: DbSession, user_id: str, first_day: date, last_day: date) -> list[dict]:
        """Main sleep seconds and duration-weighted efficiency per local wake day and device, as the sleep
        summary counts them."""
        local_end = cast(
            func.timezone("UTC", EventRecord.end_datetime)
            + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )
        has_efficiency = SleepDetails.sleep_efficiency_score.isnot(None)
        rows = (
            db_session.query(
                local_end.label("day"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
                func.sum(
                    func.coalesce(SleepDetails.sleep_total_duration_minutes * 60, EventRecord.duration_seconds, 0)
                ).label("seconds"),
                func.sum(SleepDetails.sleep_efficiency_score * EventRecord.duration_seconds).label("weighted"),
                func.sum(case((has_efficiency, EventRecord.duration_seconds), else_=0)).label("weight"),
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.SLEEP,
                _nap_condition(False),
                EventRecord.end_datetime >= utc_midnight(first_day) - timedelta(days=1),
                EventRecord.end_datetime < utc_midnight(last_day) + timedelta(days=2),
                local_end >= first_day,
                local_end <= last_day,
            )
            .group_by(
                local_end, DataSource.provider, DataSource.source, DataSource.device_model, DataSource.device_type
            )
        ).all()

        def group_of(row: Any) -> tuple:
            return row.sleep_date, row.provider, row.source, row.device_model, row.device_type

        overlapping = EventRecordRepository._overlapping_sleep(
            db_session, user_id, local_end, [row.day for row in rows], group_of
        )
        totals: list[Any] = []
        for row in rows:
            group = (row.day, row.provider, row.source, row.device_model, row.device_type)
            if sleeps := overlapping.get((group, False)):
                weighted, weight = EventRecordRepository._efficiency_sums(sleeps)
                seconds = weighted_total((sleep.asleep_seconds, share) for sleep, share in sleeps)
                changes = {"seconds": seconds, "weighted": weighted, "weight": weight}
                totals.append(SimpleNamespace(**{**row._mapping, **changes}))
            else:
                totals.append(row)
        return [
            {
                "recovery_date": row.day,
                "provider": row.provider,
                "source": row.source,
                "device_model": row.device_model,
                "device_type": row.device_type,
                "sleep_duration_seconds": int(row.seconds) if row.seconds else None,
                "sleep_efficiency_percent": round(float(row.weighted) / float(row.weight), 1) if row.weight else None,
            }
            for row in totals
        ]

    @staticmethod
    def _sleep_physiology(
        db_session: DbSession, main_sleeps_by_key: dict[tuple, list[tuple[UUID, int]]]
    ) -> dict[tuple, dict[str, float | None]]:
        """Each night's averages from its own main sleeps' aggregates, the provider's before ours, else the samples
        recorded inside the sleep (its own device's, else the user's other devices'); weighted by sleep length."""
        record_ids = [record_id for sleeps in main_sleeps_by_key.values() for record_id, _ in sleeps]
        type_ids = {get_series_type_id(series_type): key for key, series_type in _SLEEP_PHYSIOLOGY.items()}
        averages: dict[tuple[UUID, int], float] = {}
        if record_ids:
            rows = (
                db_session.query(EventRecordAggregate)
                .filter(
                    EventRecordAggregate.record_id.in_(record_ids),
                    EventRecordAggregate.series_type_definition_id.in_(type_ids),
                )
                # Ours first, so the provider's row for the same sleep overwrites it.
                .order_by(EventRecordAggregate.computed_by == ComputedBy.PROVIDER)
            )
            for row in rows:
                if row.avg is not None:
                    averages[(row.record_id, row.series_type_definition_id)] = float(row.avg)
        missing = {(record_id, type_id) for record_id in record_ids for type_id in type_ids} - set(averages)
        if missing:
            pairs = sorted(missing)
            # fork-provider: coros
            params = {
                "record_ids": [r for r, _ in pairs],
                "type_ids": [t for _, t in pairs],
                "unshared": list(UNSHARED_PROVIDERS),
            }
            # end fork-provider: coros
            # The planner prices the correlated batch high enough to JIT-compile it; compilation costs
            # far more than the short index ranges the query actually reads.
            db_session.execute(text("SET LOCAL jit = off"))
            for row in db_session.execute(_NIGHT_FROM_SAMPLES, params):
                if row.avg is not None:
                    averages[(row.record_id, row.type_id)] = float(row.avg)

        physiology: dict[tuple, dict[str, float | None]] = {}
        for key, sleeps in main_sleeps_by_key.items():
            night: dict[str, float | None] = {}
            for type_id, field in type_ids.items():
                weighted = [
                    (averages[(record_id, type_id)], max(duration, 1))
                    for record_id, duration in sleeps
                    if (record_id, type_id) in averages
                ]
                total = sum(weight for _, weight in weighted)
                night[field] = sum(value * weight for value, weight in weighted) / total if weighted else None
            physiology[key] = night
        return physiology

    def get_daily_workout_aggregates(
        self,
        db_session: DbSession,
        user_id: str,
        start_date: datetime,
        end_date: datetime,
    ) -> list[dict]:
        """Get daily workout aggregates including elevation, distance, and energy.

        Aggregates WorkoutDetails data by date for activity summaries.

        Returns list of dicts with keys:
        - workout_date, provider, source, device_model, device_type
        - elevation_meters, distance_meters, energy_burned_kcal
        """
        local_workout_date = cast(
            func.timezone("UTC", self.model.end_datetime)
            + cast(func.coalesce(self.model.zone_offset, "+00:00"), Interval),
            Date,
        )
        # The bounds as UTC calendar days, the way daily_activity cuts them. A timestamptz
        # bound cast to Date in SQL would follow the session's timezone instead.
        start_day, end_day = as_utc(start_date).date(), as_utc(end_date).date()

        results = (
            db_session.query(
                local_workout_date.label("workout_date"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
                # Sum elevation gain for all workouts on that day
                func.sum(_session_sum(SeriesType.elevation_gain)).label("elevation_sum"),
                # Sum distance for all workouts
                func.sum(_session_sum(SeriesType.distance)).label("distance_sum"),
                # Sum energy burned
                func.sum(workout_energy()).label("energy_sum"),
            )
            .join(DataSource, self.model.data_source_id == DataSource.id)
            # Use outerjoin since WorkoutDetails is optional - some workouts may not have details
            .outerjoin(WorkoutDetails, self.model.id == WorkoutDetails.record_id)
            .filter(
                DataSource.user_id == user_id,
                self.model.category == EventCategory.WORKOUT,
                self.model.end_datetime >= start_date - timedelta(days=1),
                local_workout_date >= start_day,
                local_workout_date < end_day,
            )
            .group_by(
                local_workout_date,
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
            )
            .order_by(asc(local_workout_date))
            .all()
        )

        aggregates = []
        for row in results:
            aggregates.append(
                {
                    "workout_date": row.workout_date,
                    "provider": row.provider,
                    "source": row.source,
                    "device_model": row.device_model,
                    "device_type": row.device_type,
                    "elevation_meters": float(row.elevation_sum) if row.elevation_sum is not None else None,
                    "distance_meters": float(row.distance_sum) if row.distance_sum is not None else None,
                    "energy_burned_kcal": float(row.energy_sum) if row.energy_sum is not None else None,
                }
            )
        return aggregates

    def find_adjacent_sleep_record(
        self,
        db_session: DbSession,
        user_id: str,
        start_time: datetime,
        end_time: datetime,
        threshold_minutes: int,
        source: str | None = None,
        provider: str | None = None,
        source_app_id: str | None = None,
    ) -> EventRecord | None:
        """Return the most-recent sleep session adjacent to [start_time, end_time].

        A record is adjacent when its window overlaps or is within
        *threshold_minutes* of the candidate window.  The detail relationship
        is eagerly loaded so callers can read ``sleep_stages`` without an extra
        query.

        When *provider* is provided the query is restricted to records whose
        DataSource has the same provider, preventing cross-provider merges
        (e.g. Oura sessions being merged with Garmin sessions).
        When *source* is provided an additional filter on DataSource.source is applied.
        When *source_app_id* is provided only the same writer app matches, Apple's own
        sources counting as one, like the open sessions in Redis.
        """
        threshold = timedelta(minutes=threshold_minutes)
        filters = [
            DataSource.user_id == user_id,
            self.model.category == EventCategory.SLEEP,
            self.model.type == "sleep_session",
            self.model.start_datetime <= end_time + threshold,
            self.model.end_datetime >= start_time - threshold,
        ]
        if provider is not None:
            filters.append(DataSource.provider == provider)
        if source is not None:
            filters.append(DataSource.source == source)
        if source_app_id is not None:
            filters.append(
                DataSource.source_app_id.startswith(APPLE_SOURCE_APP_PREFIX)
                if is_apple_own_source(source_app_id)
                else DataSource.source_app_id == source_app_id
            )
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .options(selectinload(self.model.sleep_detail))
            .filter(*filters)
            .order_by(self.model.start_datetime.desc())
            .with_for_update(of=self.model)
            .first()
        )

    def claim_sleep_stored_without_id(self, db_session: DbSession, user_id: str, record: EventRecordCreate) -> None:
        """Give the record's external_id to the overlapping night of its provider stored without one.

        For a provider keeping one sleep per date (Polar), an overlapping night is this one, moved or not. Nights
        stored before Polar sleep carried an id, by an old pod during a deploy, or without stages by
        dedupe_polar_sleep have none. Flushed, so the external_id lookup of the save that follows finds it
        and replaces that night.
        """
        stored = self.find_adjacent_sleep_record(
            db_session,
            user_id,
            record.start_datetime,
            record.end_datetime,
            0,
            source=record.source,
            provider=record.provider,
        )
        if stored is not None and stored.external_id is None:
            stored.external_id = record.external_id
            db_session.flush()

    def find_sleep_by_external_id(
        self, db_session: DbSession, user_id: str, provider: str, external_id: str, start_time: datetime
    ) -> EventRecord | None:
        """The user's sleep session from this provider stored under external_id, wherever it sits now.

        Of several, the one starting closest to start_time. Locks the id until commit, so a concurrent
        first delivery waits for this one's insert instead of storing a second night.
        """
        db_session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"sleep:{user_id}:{provider}:{external_id}"},
        )
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .options(selectinload(self.model.sleep_detail))
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == provider,
                self.model.category == EventCategory.SLEEP,
                self.model.type == "sleep_session",
                self.model.external_id == external_id,
            )
            .order_by(func.abs(func.extract("epoch", self.model.start_datetime - start_time)))
            .with_for_update(of=self.model)
            .first()
        )

    def sleep_in_window(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
        start: datetime,
        end: datetime,
        external_ids: Collection[str],
    ) -> Query:
        """The user's sleeps and naps from this provider that share time with the window or have one of the ids."""
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == provider,
                self.model.category == EventCategory.SLEEP,
                or_(
                    and_(self.model.start_datetime < end, self.model.end_datetime > start),
                    self.model.external_id.in_(external_ids),
                ),
            )
        )

    def lock_sleep_in_window(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
        start: datetime,
        end: datetime,
        external_ids: Collection[str],
    ) -> list[EventRecord]:
        """`sleep_in_window`, locked until commit, so two workers cannot both store the night."""
        db_session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"sleep-overlap:{user_id}:{provider}"},
        )
        return (
            self.sleep_in_window(db_session, user_id, provider, start, end, external_ids)
            .order_by(self.model.created_at)
            .populate_existing()
            .with_for_update(of=self.model)
            .all()
        )

    def replace_overlapping_sleep(self, db_session: DbSession, deliveries: list[SleepDelivery]) -> SleepReplacement:
        """Let each delivery take the place of the stored copies of its sleep; the caller stores what is new.

        Only for a provider whose ids change with every revision of a night (Garmin's hold its start and time
        asleep) and that is the one writer of its sleep: elsewhere the overlapping rows can be another app's.
        Sleeps of one user and provider whose windows overlap by any amount are the same one, whatever their data
        source. Naps are only compared with naps.

        In this order, with each user's sleep from the provider locked until commit, so revisions handled by two
        workers at once cannot both be inserted:

        1. A delivery overlapping a stored sleep of higher ``SleepDelivery.rank`` drops out.
        2. Of the deliveries left, one per sleep wins: the highest rank, then the last sent.
        3. A winner with stored copies takes the place of one, even when shorter, and the others are deleted. Id,
           window, state, copies and old scores change together or, when another sleep holds the window, not at
           all: then the copies stay as they were and the delivery is left out.

        A delivery without an external_id takes over the stored one. Accepted limit: of two tentative deliveries
        of equal rank, the one processed last stands, though nothing tells which of them is the newer. The caller
        commits.
        """
        by_owner: dict[tuple[str, str], list[SleepDelivery]] = defaultdict(list)
        for delivery in deliveries:
            provider = self.data_source_repo.provider_of(delivery.record).value
            by_owner[(delivery.record.user_id, provider)].append(delivery)
        owners = sorted(by_owner)
        for user_id, provider in owners:
            db_session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"sleep-overlap:{user_id}:{provider}"},
            )
        result = SleepReplacement()
        for user_id, provider in owners:
            self._replace_stored_sleep(db_session, user_id, provider, by_owner[(user_id, provider)], result)
        return result

    def _stored_copies(
        self, db_session: DbSession, user_id: str, provider: str, deliveries: list[SleepDelivery]
    ) -> list[StoredSleep]:
        """The user's sleeps from this provider in a delivery's window or under its external_id, newest first."""
        rows = (
            db_session.query(self.model, func.coalesce(SleepDetails.is_nap, False), SleepDetails.provider_state)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == self.model.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == provider,
                self.model.category == EventCategory.SLEEP,
                or_(
                    self.model.external_id.in_({d.record.external_id for d in deliveries if d.record.external_id}),
                    *(
                        and_(
                            self.model.start_datetime < d.record.end_datetime,
                            self.model.end_datetime > d.record.start_datetime,
                        )
                        for d in deliveries
                    ),
                ),
            )
            .order_by(self.model.created_at.desc(), self.model.id)
            # Read before the lock was held, a row in the session could be out of date
            .populate_existing()
            .with_for_update(of=self.model)
        )
        return [StoredSleep(record, is_nap, state) for record, is_nap, state in rows]

    def _replace_stored_sleep(
        self,
        db_session: DbSession,
        user_id: str,
        provider: str,
        deliveries: list[SleepDelivery],
        result: SleepReplacement,
    ) -> None:
        stored = self._stored_copies(db_session, user_id, provider, deliveries)

        def shared(delivery: SleepDelivery, copy: StoredSleep) -> timedelta:
            if delivery.is_nap != copy.is_nap:
                return timedelta(0)
            return delivery.overlap_with(copy.record.start_datetime, copy.record.end_datetime)

        def has_its_id(delivery: SleepDelivery, copy: StoredSleep) -> bool:
            external_id = delivery.record.external_id
            return bool(external_id) and delivery.is_nap == copy.is_nap and copy.record.external_id == external_id

        # Before a winner is chosen: one that is left out anyway must not take another delivery with it
        allowed = [d for d in deliveries if not any(copy.rank > d.rank and shared(d, copy) for copy in stored)]
        winners = standing_deliveries(allowed)
        # A delivery whose id is stored goes first, so another one overlapping that row does not take it
        winners.sort(key=lambda d: not any(has_its_id(d, copy) for copy in stored))

        for delivery in winners:
            copies = [copy for copy in stored if has_its_id(delivery, copy) or shared(delivery, copy)]
            if not copies:
                result.records.append(delivery.record)
                continue
            kept = max(copies, key=lambda copy: (has_its_id(delivery, copy), shared(delivery, copy)))
            extra = [copy for copy in copies if copy is not kept]
            # Without an id to go by, the same window is the same delivery sent again
            is_resent = has_its_id(delivery, kept) or (
                delivery.record.external_id is None
                and delivery.record.start_datetime == kept.record.start_datetime
                and delivery.record.end_datetime == kept.record.end_datetime
            )
            if not self._take_place(db_session, delivery, kept, extra, is_resent):
                continue
            stored = [copy for copy in stored if copy not in copies]
            result.placed[delivery.record.id] = kept.record.id
            if not is_resent:
                result.replaced.add(kept.record.id)

    def _take_place(
        self,
        db_session: DbSession,
        delivery: SleepDelivery,
        kept: StoredSleep,
        extra: list[StoredSleep],
        is_resent: bool,
    ) -> bool:
        """Turn the kept row into the delivery and delete the extra copies, in one savepoint; the details follow.

        False, with nothing changed, when another record of the kept row's source holds the delivery's window.
        """
        record, row = delivery.record, kept.record
        fields = (
            "external_id",
            "type",
            "source_name",
            "duration_seconds",
            "start_datetime",
            "end_datetime",
            "zone_offset",
        )
        changes = {
            field: value
            for field in fields
            if (value := getattr(record, field)) is not None and getattr(row, field) != value
        }
        same_state = kept.provider_state == delivery.provider_state
        if not changes and not extra and same_state:
            return True

        old = [
            (r.data_source_id, r.start_datetime, r.end_datetime, r.zone_offset)
            for r in (row, *(copy.record for copy in extra))
        ]
        # The provider's scores sit at the old ends. A re-sent night keeps the one at an end it still has. A nap
        # has none of its own: the one at its end is a night's.
        ends = {(source_id, end) for source_id, _, end, _ in old} if not delivery.is_nap else set()
        if is_resent and row.end_datetime == record.end_datetime:
            ends = {(source_id, end) for source_id, end in ends if end != record.end_datetime}
        narrowed = any(start < record.start_datetime or end > record.end_datetime for _, start, end, _ in old)
        provider = self.data_source_repo.provider_of(record)
        try:
            with db_session.begin_nested():
                # First, as one of them may hold the window the kept row moves to
                for copy in extra:
                    db_session.delete(copy.record)
                db_session.flush()
                for field, value in changes.items():
                    setattr(row, field, value)
                db_session.flush()
                if not same_state:
                    # Here and not with the details: those keep a stored value the delivery leaves out
                    db_session.execute(
                        update(SleepDetails)
                        .where(SleepDetails.record_id == row.id)
                        .values(provider_state=delivery.provider_state)
                    )
                for source_id, end in ends:
                    HealthScoreRepository(HealthScore).drop_provider_sleep_score(db_session, source_id, end)
                if narrowed:
                    # Only then: the recount takes a lock every user shares
                    data_type_coverage_repository.refresh_events(
                        db_session, [(record.user_id, provider.value, EventCategory.SLEEP.value)]
                    )
                self._record_coverage(db_session, [(record, provider, row.data_source_id)])
        except IntegrityError:
            return False
        if changes or extra:
            new = (row.data_source_id, row.start_datetime, row.end_datetime, row.zone_offset)
            mark_dirty_days(db_session, [day for window in (*old, new) for day in local_days(*window)])
        return True

    def get_source_sleep_records(
        self,
        db_session: DbSession,
        data_source_id: UUID,
        ends_from: datetime | None = None,
        ends_before: datetime | None = None,
    ) -> list[tuple[EventRecord, SleepDetails | None]]:
        """A data source's sleep records with their details, those ending in [ends_from, ends_before) when given.
        Stage timelines aren't loaded. Flushes first, so the caller's pending sessions count."""
        db_session.flush()
        query = (
            db_session.query(EventRecord, SleepDetails)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .options(defer(SleepDetails.sleep_stages))
            .filter(EventRecord.data_source_id == data_source_id, EventRecord.category == EventCategory.SLEEP)
            .order_by(EventRecord.start_datetime)
        )
        if ends_from is not None:
            query = query.filter(EventRecord.end_datetime >= ends_from)
        if ends_before is not None:
            query = query.filter(EventRecord.end_datetime < ends_before)
        return [(record, details) for record, details in query.all()]

    def set_nap_flags(self, db_session: DbSession, flags: list[tuple[SleepDetails, bool]]) -> None:
        """Set the nap flag of each sleep details row and flush."""
        for details, is_nap in flags:
            details.is_nap = is_nap
        db_session.flush()


def local_days(source_id: UUID, start: datetime, end: datetime, zone_offset: str | None) -> list[tuple[UUID, date]]:
    """The local days an event starts and ends on: rolling either up recomputes the event's own rows (a day's
    rollup reaches every session overlapping it), and no day row depends on an event. Every day in between
    would queue a 28-day cycle, or a span sent by mistake, a day at a time."""
    first, last = local_date(start, zone_offset), local_date(end, zone_offset)
    return [(source_id, day) for day in sorted({first, last})]
