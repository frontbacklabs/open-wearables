"""Repairs the computed daily totals that no longer match their samples, once per instance (fork)."""

from datetime import date
from uuid import UUID

from celery import shared_task
from sqlalchemy import Connection, event
from sqlalchemy.orm import Session, SessionTransaction

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.integrations import redis_lock
from app.repositories.data_migration_repository import DataMigrationRepository
from app.repositories.series_aggregate_repair_repository import Kind
from app.services.series_aggregate_repair import Position, delete_old_copies, repair_sources
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

MIGRATION = "repair_series_aggregates"
LOCK_KEY = "repair_series_aggregates:lock"
# Extended before every range of days, so it only runs out on a holder that stopped making progress.
LOCK_TTL_SECONDS = 1800
# Work per run; the task then queues the next one, so no single run holds a worker for long.
_BUDGET_SECONDS = 240
_COUNTS = (*(str(kind) for kind in Kind), "days", "sources")


@shared_task(name=CeleryTask.REPAIR_SERIES_AGGREGATES)
def repair_series_aggregates(
    after: str | None = None, source_id: str | None = None, day: str | None = None, failed: int = 0
) -> dict:
    """Repair daily totals from a position on for a few minutes, then queue the next run from where it stopped.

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
            run = repair_sources(
                db,
                Position(
                    UUID(after) if after else None,
                    UUID(source_id) if source_id else None,
                    date.fromisoformat(day) if day else None,
                ),
                _BUDGET_SECONDS,
                keep_alive=lambda: redis_lock.extend(LOCK_KEY, token, LOCK_TTL_SECONDS),
            )
            failed += run.done["failed"]
            if run.finished and not failed:
                migrations.mark_completed(db, MIGRATION)
                db.commit()
    finally:
        redis_lock.release(LOCK_KEY, token)
    if not run.finished:
        position = {name: str(value) if value else None for name, value in run.position._asdict().items()}
        repair_series_aggregates.apply_async(kwargs={**position, "failed": failed}, countdown=5)
    result = {"finished": run.finished, "failed": failed, **{name: run.done[name] for name in _COUNTS}}
    logger.info("Daily totals repair run ended", **result)
    return result


def bound_statements(db: Session, read_only: bool = False) -> None:
    """A live sync holding a lock fails the data source instead of stalling the run, and the planner's far too high
    cost estimates don't JIT-compile the reads."""

    @event.listens_for(db, "after_begin")
    def _set_limits(_session: Session, _transaction: SessionTransaction, connection: Connection) -> None:
        if read_only:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        connection.exec_driver_sql("SET LOCAL lock_timeout = '10s'")
        connection.exec_driver_sql("SET LOCAL jit = off")
