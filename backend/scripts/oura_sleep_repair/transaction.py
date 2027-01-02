"""Compare-and-swap a whole batch and restore its exact PostgreSQL values."""

from collections.abc import Callable
from uuid import UUID, uuid4

from sqlalchemy import delete, insert, text, update
from sqlalchemy.orm import Session

from app.models import DETAIL_MODELS, EventRecord, SleepDetails
from scripts.oura_sleep_repair import Item, encode, require
from scripts.oura_sleep_repair.plan import (
    TABLES,
    Images,
    Plan,
    State,
    account,
    build,
    context_digest,
    digest,
    snapshot,
)
from scripts.oura_sleep_repair.source import Scope, fetch, provider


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


def _write(db: Session, plan: Plan) -> list[str]:
    # Child rows of discarded records cascade. Delete scores explicitly as some
    # belong to a provider/end pair instead of an event.
    for model in reversed(TABLES):
        keys = plan.removed[model.__tablename__]
        if keys and model is not SleepDetails:
            deleted = db.scalars(delete(model).where(model.id.in_(keys)).returning(model.id))
            require(set(deleted) == set(keys), "delete_conflict")
    for model in (EventRecord, SleepDetails):
        column = SleepDetails.record_id if model is SleepDetails else EventRecord.id
        for key, values in plan.updates[model.__tablename__].items():
            changed = db.scalar(update(model).where(column == UUID(key)).values(**values).returning(column))
            require(str(changed) == key, "update_conflict")
    inserted = []
    for event, detail in plan.inserts:
        key = uuid4()
        db.execute(insert(EventRecord).values(id=key, **event))
        db.execute(insert(SleepDetails).values(record_id=key, **detail))
        inserted.append(str(key))
    return inserted


def _backup(plan: Plan, before: State, after: State, inserted: list[str]) -> Item:
    """Prove exact key sets and untouched versions, then keep only affected images."""
    deleted: Images = {}
    updated: Images = {}
    for name, rows in before.images.items():
        removed = set(map(str, plan.removed[name]))
        changed = set(plan.updates.get(name, {}))
        added = set(inserted) if name in plan.updates else set()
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
        "before": digest(before.images),
        "after": after.fingerprint(),
    }


def _restore(db: Session, receipt: Item, current: State) -> None:
    require(receipt["after"] == current.fingerprint(), "changed_post_state")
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


def preview(db: Session, scope: Scope) -> Item:
    scope.check()
    with db.begin():
        db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        _configure(db)
        token, identity, owner = account(db, scope, False)
        items = fetch(scope, token, identity)
        _schema(db)
        state = snapshot(db, scope, False)
        plan = build(scope, items, state)
        return plan.summary(context_digest(scope, owner, items), state)


def execute(
    db: Session, scope: Scope, approval: Item, save: Callable[[Item], None] | None, receipt: Item | None
) -> None:
    """Hold the sync lease through commit. Never hold SQL write locks across HTTP."""
    scope.check()
    require((save is None) != (receipt is None), "invalid_mode")
    with provider().sleep_lock(scope.user_id) as renew:
        with db.begin():
            db.execute(text("SET TRANSACTION READ ONLY"))
            token, identity, owner = account(db, scope, False)
        items = fetch(scope, token, identity)
        renew()
        with db.begin():
            _configure(db)
            _schema(db)
            require(account(db, scope, True)[2] == owner, "changed_grant")
            context = context_digest(scope, owner, items)
            if receipt is not None:
                require(
                    receipt["context"] == context and encode(receipt["approval"]) == encode(approval), "wrong_receipt"
                )
                current = snapshot(db, scope, True, tuple(receipt["previous_ids"]))
                _restore(db, receipt, current)
                require(digest(snapshot(db, scope, True).images) == receipt["before"], "undo_mismatch")
            elif save is not None:
                before = snapshot(db, scope, True)
                plan = build(scope, items, before)
                expected = plan.summary(context, before)
                require(encode(approval) == encode(expected), "stale_plan")
                require(any(expected["counts"].values()), "already_current")
                inserted = _write(db, plan)
                after = snapshot(db, scope, True)
                verified = build(scope, items, after)
                require(not any(verified.summary(context, after)["counts"].values()), "post_mismatch")
                save({"approval": expected, "context": context, **_backup(plan, before, after, inserted)})
            require(account(db, scope, True)[2] == owner, "changed_grant")
            renew()
