"""Read a versioned scope and calculate the complete replacement before any DML."""

import hashlib
import hmac
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import TypeAdapter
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
from app.services.providers.oura.sleep_nights import merge_night, nights_to_store_together, session_ids
from app.utils.config_utils import derive_secret
from app.utils.dates import local_date
from scripts.oura_sleep_repair import Item, encode, require
from scripts.oura_sleep_repair.source import Scope, Selection, Target, Window, surrounding_nights, whole_nights
from scripts.oura_sleep_repair.vitals import check_coverage, desired

VERSION = 3
TABLES = (EventRecord, SleepDetails, EventRecordAggregate, HealthScore)
Images = dict[str, dict[str, str]]


def digest(value: object) -> str:
    return hashlib.sha256(encode(value)).hexdigest()


@dataclass(frozen=True)
class Account:
    token: str = field(repr=False)
    identity: str = field(repr=False)
    version: str
    cursor: datetime | None
    linked: bool
    updated_at: datetime


def account(db: Session, scope: Target, lock: bool) -> Account:
    """Read fresh after the fetch, including the row generations, even across revoke/reconnect."""

    def read(model: Any, *where: Any) -> tuple[Any, str]:
        # Include every persisted grant column, including credential ciphertext.
        # Only the routine sync cursor has an independent monotonic check.
        version = (
            "(to_jsonb(user_connection) - 'last_synced_at')::text"
            if model is UserConnection
            else "xmin::text || ':' || ctid::text"
        )
        query = select(model, literal_column(version)).where(*where).limit(2)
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
        and source.user_connection_id in (None, connection.id)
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
    linked = source.user_connection_id is not None
    if not linked:
        require(
            source.source == "oura"
            and source.device_id is None
            and source.source_app_id is None
            and source.device_model is None,
            "ambiguous_source",
        )
        if isinstance(scope, Scope):
            # A grant rotation and a reconnect are indistinguishable here.
            require(source.created_at >= connection.updated_at, "ambiguous_grant_history")
            anchor = select(EventRecord.id).where(
                EventRecord.data_source_id == scope.source_id,
                EventRecord.category == EventCategory.SLEEP,
                EventRecord.external_id.in_(scope.sessions),
                EventRecord.start_datetime > scope.start,
                EventRecord.end_datetime < scope.end,
            )
            require(db.scalar(anchor.limit(1)) is not None, "unverified_provenance")
    key = derive_secret(settings.secret_key, "oura-repair-grant").encode()
    version = hmac.new(key, encode([user_version, grant_version, source_version]), hashlib.sha256).hexdigest()
    return Account(
        connection.access_token,
        connection.provider_user_id,
        version,
        connection.last_synced_at,
        linked,
        connection.updated_at,
    )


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


def snapshot(db: Session, scope: Scope | Selection, lock: bool, previous_ids: tuple[str, ...] = ()) -> State:
    """Include neighboring sleeps and dependencies in the guard, never in the allowlist."""
    repo = event_record_service.crud
    sessions = scope.sessions if isinstance(scope, Scope) else []
    args = (db, scope.user_id, "oura", scope.start, scope.end, [*sessions, *previous_ids])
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
    updates: dict[str, dict[str, Item]] = field(
        default_factory=lambda: {"event_record": {}, "sleep_details": {}, "event_record_aggregate": {}}
    )
    inserts: list[tuple[Item, Item]] = field(default_factory=list)

    # An existing event UUID or the index of a proposed event in inserts.
    aggregate_inserts: list[tuple[UUID | int, Item]] = field(default_factory=list)

    @property
    def changed(self) -> bool:
        return bool(self.inserts or self.aggregate_inserts or any(self.updates.values()) or any(self.removed.values()))

    def summary(self, context: str, state: State) -> Item:
        counts = {f"{name}_delete": len(keys) for name, keys in self.removed.items()}
        for name, changes in self.updates.items():
            counts[f"{name}_update"] = len(changes)
            counts[f"{name}_insert"] = len(self.aggregate_inserts if name == "event_record_aggregate" else self.inserts)
        changes = {name: sorted(map(str, keys)) for name, keys in self.removed.items()}
        return {
            "version": VERSION,
            "counts": counts,
            "digest": digest(
                [context, state.fingerprint(), counts, changes, self.updates, self.inserts, self.aggregate_inserts]
            ),
        }

    def refresh(self, row: EventRecord | SleepDetails | EventRecordAggregate, values: Item) -> None:
        key = row.record_id if isinstance(row, SleepDetails) else row.id
        changed = {k: v for k, v in values.items() if getattr(row, k) != v}
        if changed:
            self.updates[row.__tablename__][str(key)] = changed


def context_digest(scope: Scope, owner: str, items: list[Item], samples: str) -> str:
    return digest(
        [
            VERSION,
            scope.model_dump(mode="json"),
            settings.sleep_end_gap_minutes,
            owner,
            samples,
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


def validate_record(target: Target, state: State, row: EventRecord) -> None:
    require(
        row.data_source_id == target.source_id
        and row.external_id
        and row.zone_offset
        and row.type == "sleep_session"
        and row.source_name == "Oura"
        and local_date(row.end_datetime, row.zone_offset) in target.days
        and target.start < row.start_datetime < row.end_datetime < target.end,
        "ambiguous_record",
    )
    detail = state.details.get(row.id)
    require(
        detail and detail.is_nap is False and detail.sleep_stages and not detail.provider_state, "nap_or_incomplete"
    )


def prove_provenance(owner: Account, scope: Scope, items: list[Item], state: State) -> None:
    """An unlinked source can only refresh one already-identical key and interval in place."""
    if owner.linked:
        return
    require(len(scope.windows) == len(scope.sessions) == 1, "unverified_provenance")
    span = scope.windows[0]
    key = scope.sessions[0]
    matches = [r for r in state.events if r.external_id == key or overlaps(window(r), span)]
    require(len(matches) == 1, "unverified_provenance")
    row = matches[0]
    validate_record(scope, state, row)
    require(
        row.external_id == key and window(row) == span and row.created_at >= owner.updated_at, "unverified_provenance"
    )
    groups, _ = whole_nights(scope, items)
    require(len(groups) == 1 and len(groups[0]) == 1 and window(groups[0][0][0]) == span, "unverified_provenance")


def inventory(
    db: Session, selection: Selection, row: EventRecord, state: State, items: list[Item], linked: bool
) -> tuple[Item, Item | None]:
    """Construct a hypothetical scope in memory only. Never expand to a second stored event."""
    old = window(row)
    proposed = []
    keys = []
    groups, _ = surrounding_nights(selection, items, [old], {str(row.external_id)})
    for group in groups:
        span = window(merge_night(group)[0])
        if overlaps(span, old):
            proposed.append(span)
            keys.extend(session_ids(group))
        else:
            require(row.external_id not in session_ids(group), "moved_session")
    result: Item = {"sessions": len(keys), "nights": len(proposed), "unverified_provenance": int(not linked)}
    if not keys:
        return {**result, "reason": "absent"}, None
    for other in state.events:
        if other.id != row.id:
            require(
                not any(overlaps(window(other), w) for w in proposed),
                "unlisted_record",
            )
    require(len(keys) <= 16 and len(set([old, *proposed])) <= 16, "oversize_window")
    scope = Scope(
        **selection.model_dump(exclude={"event_id"}), sessions=keys, windows=list(dict.fromkeys([old, *proposed]))
    )
    scope.check()
    plan = build(db, scope, items, state)
    result["reason"] = "candidate_replacement" if plan.changed else "unchanged"
    windows = TypeAdapter(list[Window])
    return result, {
        "sessions": keys,
        "stored": windows.dump_python([old], mode="json"),
        "proposed": windows.dump_python(proposed, mode="json"),
        "provenance": "linked" if linked else "unverified",
    }


def build(db: Session, scope: Scope, items: list[Item], state: State) -> Plan:
    groups, by_id = whole_nights(scope, items)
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
        validate_record(scope, state, row)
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
    check_coverage(db, scope.source_id, stored, state.aggregates)
    # replace_nights keeps a matching id unless another night takes that exact slot.
    for (record, detail), group in zip(nights, groups, strict=True):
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
            target: UUID | int = same.id
            kept.add(same.id)
            plan.refresh(same, event)
            plan.refresh(state.details[same.id], values)
        else:
            target = len(plan.inserts)
            plan.inserts.append((event, values))

        pending = desired(db, scope.source_id, window(record), group, by_id)
        for aggregate in state.aggregates:
            if aggregate.record_id != target:
                continue
            stats = pending.pop((aggregate.series_type_definition_id, aggregate.computed_by), None)
            if stats is None:
                plan.removed["event_record_aggregate"].append(aggregate.id)
            else:
                plan.refresh(aggregate, stats)
        for (metric, computed_by), stats in pending.items():
            plan.aggregate_inserts.append(
                (target, {"series_type_definition_id": metric, "computed_by": computed_by, **stats})
            )

    removed = [row.id for row in stored if row.id not in kept]
    plan.removed["event_record"] = removed
    plan.removed["sleep_details"] = removed
    plan.removed["event_record_aggregate"].extend(row.id for row in state.aggregates if row.record_id in removed)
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

    if plan.changed:
        require(set(old + windows) == set(scope.windows), "missing_window")
        # An ID move alone must not join unrelated nights. A split must share
        # a stored interval by time as well as belonging to one provider batch.
        batches = nights_to_store_together(groups, [(start, end, None) for start, end in old])
        require(len(batches) == 1, "separate_nights")
    return plan
