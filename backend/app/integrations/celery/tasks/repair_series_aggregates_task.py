"""Repairs the computed daily totals that no longer match their samples, once per instance (fork)."""

import json
from datetime import date
from typing import cast
from uuid import UUID

from celery import shared_task
from sqlalchemy import Connection, event
from sqlalchemy.orm import Session, SessionTransaction

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.integrations import redis_lock
from app.integrations.redis_client import get_redis_client
from app.repositories.data_migration_repository import DataMigrationRepository
from app.repositories.series_aggregate_repair_repository import Kind
from app.services.series_aggregate_repair import Position, delete_old_copies, repair_sources
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

MIGRATION = "repair_series_aggregates"
LOCK_KEY = "repair_series_aggregates:lock"
# Where the pass stands and how many sources failed in it, so that any run goes on with it. If lost, it starts again.
POSITION_KEY = "repair_series_aggregates:position"
# Extended before every range of days, so it only runs out on a holder that stopped making progress.
LOCK_TTL_SECONDS = 1800
# Work per run; the task then queues the next one, so no single run holds a worker for long.
_BUDGET_SECONDS = 240
_COUNTS = (*(str(kind) for kind in Kind), "days", "sources")


@shared_task(name=CeleryTask.REPAIR_SERIES_AGGREGATES)
def repair_series_aggregates() -> dict:
    """Repair daily totals for a few minutes from where the last run stopped, then queue the next run.

    Queued at startup and every 15 minutes by beat until recorded as done, so a lost run picks up again; one run
    at a time. A failing data source is logged and skipped, and the run is then not recorded, so a later one goes
    over the sources again. Once recorded, a run only deletes the saved copies older than 30 days.
    """
    token = redis_lock.acquire(LOCK_KEY, LOCK_TTL_SECONDS)
    if token is None:
        return {"skipped": "previous_run_in_progress"}
    try:
        with SessionLocal() as db:
            bound_statements(db)
            migrations = DataMigrationRepository()
            if migrations.is_completed(db, MIGRATION):
                return {"skipped": "done", "deleted_copies": delete_old_copies(db, _BUDGET_SECONDS)}
            position, failed = _load_position()
            run = repair_sources(
                db,
                position,
                _BUDGET_SECONDS,
                keep_alive=lambda: redis_lock.extend(LOCK_KEY, token, LOCK_TTL_SECONDS),
            )
            failed += run.done["failed"]
            if run.finished and not failed:
                migrations.mark_completed(db, MIGRATION)
                db.commit()
            # Not if another run has taken over: it has a position of its own.
            if redis_lock.extend(LOCK_KEY, token, LOCK_TTL_SECONDS):
                _save_position(None if run.finished else run.position, failed)
    finally:
        redis_lock.release(LOCK_KEY, token)
    if not run.finished:
        repair_series_aggregates.apply_async(countdown=5)
    result = {"finished": run.finished, "failed": failed, **{name: run.done[name] for name in _COUNTS}}
    logger.info("Daily totals repair run ended", **result)
    return result


def _load_position() -> tuple[Position, int]:
    stored = cast(str | None, get_redis_client().get(POSITION_KEY))
    if stored is None:
        return Position(), 0
    after, source_id, day, failed = json.loads(stored)
    position = Position(
        UUID(after) if after else None,
        UUID(source_id) if source_id else None,
        date.fromisoformat(day) if day else None,
    )
    return position, failed


def _save_position(position: Position | None, failed: int) -> None:
    """None ends the pass: the next one starts from the first source."""
    if position is None:
        get_redis_client().delete(POSITION_KEY)
        return
    get_redis_client().set(POSITION_KEY, json.dumps([*(str(value) if value else None for value in position), failed]))


def bound_statements(db: Session, read_only: bool = False) -> None:
    """A live sync holding a lock fails the data source instead of stalling the run, and the planner's far too high
    cost estimates don't JIT-compile the reads."""

    @event.listens_for(db, "after_begin")
    def _set_limits(_session: Session, _transaction: SessionTransaction, connection: Connection) -> None:
        if read_only:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        connection.exec_driver_sql("SET LOCAL lock_timeout = '10s'")
        connection.exec_driver_sql("SET LOCAL jit = off")
