"""Read a versioned scope and calculate the complete replacement before any DML."""

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import literal_column, or_, select
from sqlalchemy.orm import Session

from app.config import settings
from app.models import (
    DETAIL_MODELS,
    DataSource,
    EventRecord,
    EventRecordAggregate,
    HealthScore,
    SleepDetails,
    User,
    UserConnection,
)
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import EventCategory, HealthScoreCategory, ProviderName
from app.services.event_record_service import event_record_service
from app.services.providers.oura.sleep_nights import merge_night, nights_to_store_together
from app.utils.dates import local_date
from scripts.oura_sleep_repair import Item, encode, require
from scripts.oura_sleep_repair.source import Scope, Window, whole_nights

VERSION = 1
TABLES = (EventRecord, SleepDetails, EventRecordAggregate, HealthScore)
Images = dict[str, dict[str, str]]


def digest(value: object) -> str:
    return hashlib.sha256(encode(value)).hexdigest()


def account(db: Session, scope: Scope, lock: bool) -> tuple[str, str, str]:
    """Read fresh after the fetch, including the row generations, even across revoke/reconnect."""

    def read(model: Any, *where: Any) -> tuple[Any, str]:
        query = select(model, literal_column("xmin::text || ':' || ctid::text")).where(*where).limit(2)
        if lock:
            query = query.with_for_update(nowait=True)
        rows = db.execute(query.execution_options(populate_existing=True)).all()
        require(len(rows) == 1, "missing_or_ambiguous_owner")
        return rows[0][0], rows[0][1]

    _, user_version = read(User, User.id == scope.user_id)
    connection, grant_version = read(
        UserConnection, UserConnection.user_id == scope.user_id, UserConnection.provider == "oura"
    )
    require(connection.id == scope.connection_id and connection.status == ConnectionStatus.ACTIVE, "disconnected")
    require(
        connection.provider_user_id
        and connection.access_token
        and connection.token_expires_at
        and connection.token_expires_at > datetime.now(UTC),
        "token_unavailable",
    )
    source, source_version = read(
        DataSource, DataSource.user_id == scope.user_id, DataSource.provider == ProviderName.OURA
    )
    require(
        source.id == scope.source_id
        and source.user_connection_id == connection.id
        and source.created_at >= connection.created_at,
        "ambiguous_source",
    )
    owners = db.scalars(
        select(UserConnection.id)
        .where(
            UserConnection.provider == "oura",
            UserConnection.provider_user_id == connection.provider_user_id,
            UserConnection.status == ConnectionStatus.ACTIVE,
        )
        .limit(2)
    ).all()
    require(len(owners) == 1, "ambiguous_account")
    version = digest([user_version, grant_version, source_version, connection.provider_user_id])
    return connection.access_token, connection.provider_user_id, version


@dataclass
class State:
    events: list[EventRecord]
    details: dict[UUID, SleepDetails]
    aggregates: list[EventRecordAggregate]
    scores: list[HealthScore]
    images: Images
    versions: Images

    def fingerprint(self) -> str:
        return digest([self.images, self.versions])


def snapshot(db: Session, scope: Scope, lock: bool, previous_ids: tuple[str, ...] = ()) -> State:
    """Include neighboring sleeps and dependencies in the guard, never in the allowlist."""
    repo = event_record_service.crud
    args = (db, scope.user_id, "oura", scope.start, scope.end, [*scope.sessions, *previous_ids])
    if lock:
        repo.lock_sleep_in_window(*args)
    ids = repo.sleep_in_window(*args).with_entities(EventRecord.id).limit(257).subquery()
    images: Images = {}
    versions: Images = {}

    def rows(model: Any, condition: Any) -> list[Any]:
        name = model.__tablename__
        images[name], versions[name] = {}, {}
        # PostgreSQL composite text is reversible without passing numerics through floats
        # or conflating JSON null and SQL NULL. The table name comes from the model.
        query = (
            select(model, literal_column(f"{name}::text"), literal_column("xmin::text || ':' || ctid::text"))
            .where(condition)
            .limit(1025)
        )
        if lock:
            query = query.with_for_update(nowait=True)
        result = []
        for obj, image, version in db.execute(query.execution_options(populate_existing=True)):
            key = str(obj.record_id if model is SleepDetails else obj.id)
            images[name][key] = image
            versions[name][key] = version
            result.append(obj)
        require(len(result) <= 1024, "oversize_state")
        return result

    events = rows(EventRecord, EventRecord.id.in_(select(ids.c.id)))
    require(0 < len(events) <= 256, "missing_or_oversize_state")
    # Include old identities in the guard even if their replacement has a new ID.
    # A copy outside the padded range must never become a second copy on undo.
    external = [row.external_id for row in events if row.external_id]
    require(len(set(external)) == len(external), "ambiguous_id")
    duplicate = select(EventRecord.id).where(
        EventRecord.data_source_id == scope.source_id,
        EventRecord.category == EventCategory.SLEEP,
        EventRecord.external_id.in_(external),
        EventRecord.id.not_in([row.id for row in events]),
    )
    require(db.scalar(duplicate.limit(1)) is None, "ambiguous_id")
    keys = [event.id for event in events]
    details = rows(SleepDetails, SleepDetails.record_id.in_(keys))
    for model in DETAIL_MODELS.values():
        if model is not SleepDetails:
            require(
                db.scalar(select(model.record_id).where(model.record_id.in_(keys)).limit(1)) is None,
                "foreign_dependency",
            )
    aggregates = rows(EventRecordAggregate, EventRecordAggregate.record_id.in_(keys))
    scores = rows(
        HealthScore,
        or_(
            HealthScore.event_record_id.in_(keys),
            (HealthScore.user_id == scope.user_id)
            & (HealthScore.provider == ProviderName.OURA)
            & (HealthScore.category == HealthScoreCategory.SLEEP)
            & HealthScore.recorded_at.between(scope.start, scope.end),
        ),
    )
    return State(events, {d.record_id: d for d in details}, aggregates, scores, images, versions)


@dataclass
class Plan:
    removed: dict[str, list[UUID]] = field(default_factory=lambda: {model.__tablename__: [] for model in TABLES})
    updates: dict[str, dict[str, Item]] = field(default_factory=lambda: {"event_record": {}, "sleep_details": {}})
    inserts: list[tuple[Item, Item]] = field(default_factory=list)

    def summary(self, context: str, state: State) -> Item:
        counts = {f"{name}_delete": len(keys) for name, keys in self.removed.items()}
        for name, changes in self.updates.items():
            counts[f"{name}_update"] = len(changes)
            counts[f"{name}_insert"] = len(self.inserts)
        changes = {name: sorted(map(str, keys)) for name, keys in self.removed.items()}
        return {
            "version": VERSION,
            "counts": counts,
            "digest": digest([context, state.fingerprint(), counts, changes, self.updates, self.inserts]),
        }

    def refresh(self, row: EventRecord | SleepDetails, values: Item) -> None:
        key = row.id if isinstance(row, EventRecord) else row.record_id
        changed = {k: v for k, v in values.items() if getattr(row, k) != v}
        if changed:
            self.updates[row.__tablename__][str(key)] = changed


def context_digest(scope: Scope, owner: str, items: list[Item]) -> str:
    return digest(
        [
            VERSION,
            scope.model_dump(mode="json"),
            settings.sleep_end_gap_minutes,
            owner,
            sorted(items, key=lambda item: item["id"]),
        ]
    )


def window(row: Any) -> Window:
    return row.start_datetime, row.end_datetime


def overlaps(left: Window, right: Window) -> bool:
    return left[0] < right[1] and right[0] < left[1]


def _covered(span: Window, sessions: list[Window]) -> bool:
    start, end = span
    for a, b in sorted(sessions):
        if a <= start < b:
            start = b
    return start >= end


def build(scope: Scope, items: list[Item], state: State) -> Plan:
    groups = whole_nights(scope, items)
    nights = [merge_night(group) for group in groups]
    windows = [window(record) for record, _ in nights]
    require(set(windows).issubset(scope.windows), "unlisted_night")
    periods = [window(r) for group in groups for r, _ in group]
    stored = []
    for row in state.events:
        matches = row.external_id in scope.sessions or any(overlaps(window(row), w) for w in windows)
        if not matches:
            continue
        require(row.data_source_id == scope.source_id and window(row) in scope.windows, "unlisted_record")
        require(
            row.external_id
            and row.zone_offset
            and row.type == "sleep_session"
            and row.source_name == "Oura"
            and local_date(row.end_datetime, row.zone_offset) in scope.days,
            "ambiguous_record",
        )
        detail = state.details.get(row.id)
        require(
            detail and detail.is_nap is False and detail.sleep_stages and not detail.provider_state, "nap_or_incomplete"
        )
        # A split may expose a real gap. Every previously recorded stage must still have
        # positive source coverage. A matching id alone cannot erase the old window.
        for stage in state.details[row.id].sleep_stages or []:
            span = datetime.fromisoformat(stage["start_time"]), datetime.fromisoformat(stage["end_time"])
            require(
                row.start_datetime <= span[0] < span[1] <= row.end_datetime and _covered(span, periods),
                "uncovered_stage",
            )
        require(
            any(start <= row.start_datetime < end for start, end in periods)
            and any(start < row.end_datetime <= end for start, end in periods),
            "uncovered_boundary",
        )
        stored.append(row)
    require(stored, "missing_stored_night")
    old = [window(r) for r in stored]
    require(all(any(overlaps(w, o) for o in old) for w in periods), "unanchored_night")
    require(all(any(overlaps(w, o) for w in windows) for o in old), "uncovered_record")
    require(
        min(a for a, _ in old) == min(a for a, _ in windows) and max(b for _, b in old) == max(b for _, b in windows),
        "changed_coverage",
    )
    for row in state.events:
        if row not in stored:
            require(not any(overlaps(window(row), w) for w in old), "overlapping_neighbor")
    for item in items:
        if item["id"] not in scope.sessions:
            other = datetime.fromisoformat(item["bedtime_start"]), datetime.fromisoformat(item["bedtime_end"])
            require(
                not any(overlaps(other, w) for w in old) and all(item["id"] != r.external_id for r in stored),
                "unlisted_split_or_move",
            )

    plan = Plan()
    kept = set()
    # replace_nights keeps a matching id unless another night takes that exact slot.
    for record, detail in nights:
        same = next((r for r in stored if r.external_id == record.external_id), None)
        event = record.model_dump(
            include={
                "external_id",
                "start_datetime",
                "end_datetime",
                "zone_offset",
                "duration_seconds",
                "type",
                "category",
                "source_name",
            }
        )
        event["data_source_id"] = scope.source_id
        values = event_record_service.event_record_detail_repo._creation_data(detail, EventCategory.SLEEP)
        values.pop("record_id")
        if same and (window(same) == window(record) or window(same) not in windows):
            kept.add(same.id)
            plan.refresh(same, event)
            plan.refresh(state.details[same.id], values)
        else:
            plan.inserts.append((event, values))

    removed = [row.id for row in stored if row.id not in kept]
    plan.removed["event_record"] = removed
    plan.removed["sleep_details"] = removed
    plan.removed["event_record_aggregate"] = [row.id for row in state.aggregates if row.record_id in removed]
    abandoned = {b for _, b in old} - {b for _, b in windows}
    for score in state.scores:
        if score.event_record_id in kept:
            require(score.recorded_at not in abandoned, "stale_linked_score")
        if score.event_record_id in removed or (score.event_record_id is None and score.recorded_at in abandoned):
            require(
                score.user_id == scope.user_id
                and score.data_source_id in (None, scope.source_id)
                and score.category == HealthScoreCategory.SLEEP
                and score.provider in (ProviderName.OURA, ProviderName.INTERNAL),
                "foreign_score",
            )
            plan.removed["health_score"].append(score.id)

    if removed or plan.inserts or any(plan.updates.values()):
        require(set(old + windows) == set(scope.windows), "missing_window")
        # An ID move alone must not join unrelated nights. A split must share
        # a stored interval by time as well as belonging to one provider batch.
        batches = nights_to_store_together(groups, [(start, end, None) for start, end in old])
        require(len(batches) == 1, "separate_nights")
    return plan
