"""Compare-and-swap a whole batch and restore its exact PostgreSQL values."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import datetime
from uuid import UUID, uuid4

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESSIV
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.orm import Session

from app.config import settings
from app.integrations import rollup_queue
from app.models import DETAIL_MODELS, EventRecord, EventRecordAggregate, SleepDetails
from app.utils.config_utils import derive_secret
from scripts.oura_sleep_repair import Item, SkipError, encode, require
from scripts.oura_sleep_repair.plan import (
    TABLES,
    Images,
    Plan,
    State,
    account,
    build,
    context_digest,
    digest,
    inventory,
    prove_provenance,
    snapshot,
    validate_record,
)
from scripts.oura_sleep_repair.source import Scope, Selection, fetch, provider
from scripts.oura_sleep_repair.vitals import sample_guard


def _schema(db: Session) -> None:
    # Row filters can hide children from the backup, and custom triggers can
    # change tables outside the approved write set.
    unsafe = db.scalar(
        text("""
        SELECT EXISTS (
            SELECT FROM pg_class AS t
            WHERE t.oid IN ('event_record'::regclass, 'sleep_details'::regclass,
                'event_record_aggregate'::regclass, 'health_score'::regclass)
            AND (t.relrowsecurity OR t.relhasrules OR EXISTS (
                SELECT FROM pg_trigger WHERE tgrelid = t.oid AND NOT tgisinternal
            ))
        )
    """)
    )
    require(not unsafe, "unsupported_schema")
    # A source lock fences new samples only with the expected foreign key.
    # Hidden readings would also make a complete session rollup impossible.
    samples_safe = db.scalar(
        text("""
        SELECT EXISTS (
            SELECT FROM pg_constraint c
            JOIN pg_class s ON c.conrelid = s.oid
            JOIN pg_attribute a ON a.attrelid = s.oid AND c.conkey = ARRAY[a.attnum]
            JOIN pg_attribute b ON b.attrelid = c.confrelid AND c.confkey = ARRAY[b.attnum]
            WHERE s.oid = 'series_sample'::regclass AND NOT s.relrowsecurity
                AND c.contype = 'f' AND c.convalidated AND a.attname = 'data_source_id'
                AND c.confrelid = 'data_source'::regclass AND b.attname = 'id'
        )
    """)
    )
    require(samples_safe, "aggregate_coverage")
    # Protect against additional cascades in a different database revision. Other
    # detail tables are checked for actual references by snapshot().
    children = db.execute(
        text("""
        SELECT c.confrelid::regclass::text, c.conrelid::regclass::text, a.attname
        FROM pg_constraint c LEFT JOIN pg_attribute a
            ON a.attrelid = c.conrelid AND c.conkey = ARRAY[a.attnum]
        WHERE c.contype = 'f' AND c.confrelid IN ('event_record'::regclass, 'sleep_details'::regclass,
            'event_record_aggregate'::regclass, 'health_score'::regclass)
    """)
    )
    allowed = {model.__tablename__ for model in DETAIL_MODELS.values()} | {"event_record_aggregate", "health_score"}
    for parent, child, field in children:
        expected = "event_record_id" if child == "health_score" else "record_id"
        require(parent == "event_record" and child in allowed and field == expected, "unknown_dependency")


def _write(db: Session, plan: Plan) -> tuple[list[str], list[str]]:
    # Child rows of discarded records cascade. Delete scores explicitly as some
    # belong to a provider/end pair instead of an event.
    for model in reversed(TABLES):
        keys = plan.removed[model.__tablename__]
        if keys and model is not SleepDetails:
            deleted = db.scalars(delete(model).where(model.id.in_(keys)).returning(model.id))
            require(set(deleted) == set(keys), "delete_conflict")
    for model in (EventRecord, SleepDetails, EventRecordAggregate):
        column = SleepDetails.record_id if model is SleepDetails else model.id
        for key, values in plan.updates[model.__tablename__].items():
            changed = db.scalar(update(model).where(column == UUID(key)).values(**values).returning(column))
            require(str(changed) == key, "update_conflict")
    inserted = []
    for event, detail in plan.inserts:
        key = uuid4()
        db.execute(insert(EventRecord).values(id=key, **event))
        db.execute(insert(SleepDetails).values(record_id=key, **detail))
        inserted.append(str(key))
    aggregates = []
    for target, values in plan.aggregate_inserts:
        record_id = UUID(inserted[target]) if isinstance(target, int) else target
        key = uuid4()
        db.execute(insert(EventRecordAggregate).values(id=key, record_id=record_id, **values))
        aggregates.append(str(key))
    return inserted, aggregates


def _backup(plan: Plan, before: State, after: State, inserted: list[str], aggregates: list[str]) -> Item:
    """Prove exact key sets and untouched versions, then keep only affected images."""
    deleted: Images = {}
    updated: Images = {}
    for name, rows in before.images.items():
        removed = set(map(str, plan.removed[name]))
        changed = set(plan.updates.get(name, {}))
        added = set(inserted) if name in ("event_record", "sleep_details") else set()
        if name == "event_record_aggregate":
            added = set(aggregates)
        require(after.images[name].keys() == (rows.keys() - removed) | added, "unexpected_keys")
        for key in rows.keys() - removed - changed:
            require(
                rows[key] == after.images[name][key] and before.versions[name][key] == after.versions[name][key],
                "unexpected_change",
            )
        deleted[name] = {key: rows[key] for key in removed}
        updated[name] = {key: rows[key] for key in changed}
    return {
        "previous_ids": [r.external_id for r in before.events if r.id in plan.removed["event_record"]],
        "deleted": deleted,
        "updated": updated,
        "inserted": inserted,
        "inserted_aggregates": aggregates,
        "before": digest(before.images),
        "after": after.fingerprint(),
    }


def _restore(db: Session, receipt: Item, current: State) -> None:
    require(receipt["after"] == current.fingerprint(), "changed_post_state")
    aggregates = {UUID(key) for key in receipt["inserted_aggregates"]}
    if aggregates:
        deleted = db.scalars(
            delete(EventRecordAggregate)
            .where(EventRecordAggregate.id.in_(aggregates))
            .returning(EventRecordAggregate.id)
        )
        require(set(deleted) == aggregates, "undo_conflict")
    inserted = {UUID(key) for key in receipt["inserted"]}
    if inserted:
        require(inserted.issubset(current.details), "missing_insert")
        gone = db.scalars(delete(EventRecord).where(EventRecord.id.in_(inserted)).returning(EventRecord.id))
        require(set(gone) == inserted, "undo_conflict")
    for model in TABLES:
        name = model.__tablename__
        pk = "record_id" if model is SleepDetails else "id"
        # Identifiers are fixed by the models, never taken from the artifact.
        columns = ", ".join(column.name for column in model.__table__.columns)
        for key, image in receipt["updated"][name].items():
            require(key in current.images[name], "undo_conflict")
            sql = text(
                f"UPDATE {name} SET ({columns}) = "
                f"(SELECT {columns} FROM (SELECT (CAST(:image AS {name})).*) original) "
                f"WHERE {pk} = :key RETURNING {pk}"
            )
            require(db.scalar(sql, {"image": image, "key": UUID(key)}) == UUID(key), "undo_conflict")
        for key, image in receipt["deleted"][name].items():
            sql = text(f"INSERT INTO {name} SELECT (CAST(:image AS {name})).* RETURNING {pk}")
            require(db.scalar(sql, {"image": image}) == UUID(key), "undo_conflict")


def _configure(db: Session) -> None:
    db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
    db.execute(text("SET LOCAL DateStyle = 'ISO, YMD'"))
    db.execute(text("SET LOCAL extra_float_digits = 3"))
    db.execute(text("SET LOCAL lock_timeout = '2s'"))


def _read_only(db: Session) -> None:
    db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
    _configure(db)


def discover(db: Session, selection: Selection) -> tuple[Item, Item | None]:
    selection.check()
    with db.begin():
        _read_only(db)
        owner = account(db, selection, False)
        _schema(db)
        state = snapshot(db, selection, False)
        matches = [row for row in state.events if row.id == selection.event_id]
        require(len(matches) == 1, "missing_stored_night")
        validate_record(selection, state, matches[0])
        before = state.fingerprint()
    items = fetch(selection, owner.token, owner.identity)
    # A disconnect, erasure or sleep edit during pagination invalidates even
    # a read-only inventory. Never export a key belonging to a different row.
    with db.begin():
        _read_only(db)
        current = account(db, selection, False)
        require(current.version == owner.version, "changed_grant")
        _check_cursor(current.cursor, owner.cursor)
        state = snapshot(db, selection, False)
        require(state.fingerprint() == before, "changed_state")
        row = next(row for row in state.events if row.id == selection.event_id)
        result, candidates = inventory(db, selection, row, state, items, current.linked)
        if candidates:
            conflict = select(EventRecord.id).where(
                EventRecord.data_source_id == selection.source_id,
                EventRecord.id != selection.event_id,
                EventRecord.external_id.in_(candidates["sessions"]),
            )
            require(db.scalar(conflict.limit(1)) is None, "unlisted_record")
        return result, candidates


def _cursor_cipher() -> AESSIV:
    # Deterministic authenticated encryption keeps repeated previews identical
    # without printing the sync time. Bind the minimum cursor to this exact plan.
    return AESSIV(bytes.fromhex(derive_secret(settings.secret_key, "oura-repair-cursor")))


def _check_cursor(current: datetime | None, minimum: datetime | None) -> None:
    require(minimum is None or (current is not None and current >= minimum), "regressed_cursor")


def _check_approval(approval: Item, expected: Item, cursor: datetime | None) -> None:
    checkpoint = approval.get("cursor")
    if not isinstance(checkpoint, str) or encode(approval) != encode({**expected, "cursor": checkpoint}):
        raise SkipError("stale_plan")
    try:
        sealed = bytes.fromhex(checkpoint)
        require(sealed.hex() == checkpoint, "stale_plan")
        value = _cursor_cipher().decrypt(sealed, [expected["digest"].encode()])
    except (InvalidTag, ValueError) as error:
        raise SkipError("stale_plan") from error
    _check_cursor(cursor, datetime.fromisoformat(value.decode()) if value else None)


def preview(db: Session, scope: Scope) -> Item:
    scope.check()
    with db.begin():
        _read_only(db)
        owner = account(db, scope, False)
        items = fetch(scope, owner.token, owner.identity)
        _schema(db)
        state = snapshot(db, scope, False)
        prove_provenance(owner, scope, items, state)
        plan = build(db, scope, items, state)
        summary = plan.summary(context_digest(scope, owner.version, items, sample_guard(db, scope, False)), state)
        cursor = owner.cursor.isoformat().encode() if owner.cursor else b""
        summary["cursor"] = _cursor_cipher().encrypt(cursor, [summary["digest"].encode()]).hex()
        return summary


@contextmanager
def _rollup_lock() -> Generator[str]:
    # Keep retention and rollup from racing the snapshot, inserts and commit.
    token = rollup_queue.take_lock()
    if token is None:
        raise SkipError("rollup_busy")
    try:
        yield token
    finally:
        rollup_queue.release_lock(token)


def execute(
    db: Session, scope: Scope, approval: Item, save: Callable[[Item], None] | None, receipt: Item | None
) -> None:
    """Hold the sync lease through commit. Never hold SQL write locks across HTTP."""
    scope.check()
    require((save is None) != (receipt is None), "invalid_mode")
    with provider().sleep_lock(scope.user_id) as renew:
        with db.begin():
            _read_only(db)
            initial = account(db, scope, False)
        items = fetch(scope, initial.token, initial.identity)
        renew()
        with _rollup_lock() as token, db.begin():
            _configure(db)
            _schema(db)
            owner = account(db, scope, True)
            require(owner.version == initial.version, "changed_grant")
            _check_cursor(owner.cursor, initial.cursor)
            samples = sample_guard(db, scope, True)
            context = context_digest(scope, owner.version, items, samples)
            if receipt is not None:
                require(
                    receipt["context"] == context and encode(receipt["approval"]) == encode(approval), "wrong_receipt"
                )
                current = snapshot(db, scope, True, tuple(receipt["previous_ids"]))
                _check_cursor(initial.cursor, datetime.fromisoformat(receipt["cursor"]) if receipt["cursor"] else None)
                prove_provenance(owner, scope, items, current)
                _restore(db, receipt, current)
                require(digest(snapshot(db, scope, True).images) == receipt["before"], "undo_mismatch")
            elif save is not None:
                before = snapshot(db, scope, True)
                prove_provenance(owner, scope, items, before)
                plan = build(db, scope, items, before)
                expected = plan.summary(context, before)
                _check_approval(approval, expected, initial.cursor)
                require(any(expected["counts"].values()), "already_current")
                inserted, aggregates = _write(db, plan)
                after = snapshot(db, scope, True)
                verified = build(db, scope, items, after)
                require(not any(verified.summary(context, after)["counts"].values()), "post_mismatch")
                save(
                    {
                        "approval": approval,
                        "context": context,
                        "cursor": owner.cursor.isoformat() if owner.cursor else None,
                        **_backup(plan, before, after, inserted, aggregates),
                    }
                )
            require(sample_guard(db, scope, True) == samples, "changed_samples")
            require(account(db, scope, True) == owner, "changed_grant")
            if not rollup_queue.extend_lock(token):
                raise TimeoutError
            renew()
