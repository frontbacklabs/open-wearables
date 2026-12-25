"""Erase detached data sources in short committed batches (fork). See rule 41 in the root AGENTS.md."""

import time
from collections import Counter
from uuid import UUID

from celery import current_app as celery_app
from celery.exceptions import SoftTimeLimitExceeded

from app.constants.celery_tasks import CeleryTask
from app.database import DbSession
from app.repositories.detached_sources import detached_source_repository
from app.utils.logging_setup import describe_error
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

_SOURCES_PER_QUERY = 100


def schedule_detached_purge(countdown: int = 0) -> None:
    """Queue the purge. Never fails the caller: beat runs the same task and picks up whatever is left."""
    try:
        celery_app.send_task(CeleryTask.PURGE_DETACHED_SOURCES, countdown=countdown)
    except Exception as exc:
        logger.error("Failed to queue the detached source purge", error=describe_error(exc), alert=True)


def purge_detached_sources(db: DbSession, budget_seconds: float) -> bool:
    """Purge every detached source, one after the other; False when the budget ran out first.

    Each batch commits, so an interrupted run loses nothing. A source that fails or that a writer has locked is
    left for a later run.
    """
    deadline = time.monotonic() + budget_seconds
    seen: list[UUID] = []
    while sources := detached_source_repository.next_sources(db, seen, _SOURCES_PER_QUERY):
        db.commit()
        for source_id, provider in sources:
            seen.append(source_id)
            try:
                if not _purge_source(db, source_id, provider, deadline):
                    return False
            except SoftTimeLimitExceeded:
                db.rollback()
                raise
            except Exception as exc:
                db.rollback()
                logger.error(
                    "Detached source purge failed",
                    data_source_id=str(source_id),
                    provider=provider,
                    error=describe_error(exc),
                    alert=True,
                )
    db.rollback()
    return True


def _purge_source(db: DbSession, source_id: UUID, provider: str, deadline: float) -> bool:
    """False when time ran out before the source was gone; True when it is gone or not ours to purge now."""
    deleted: Counter[str] = Counter()
    while time.monotonic() < deadline:
        batch = detached_source_repository.purge_batch(db, source_id)
        db.commit()
        if batch is None:
            return True
        deleted[batch.table] += batch.rows
        if batch.finished:
            logger.info(
                "Detached source purged",
                data_source_id=str(source_id),
                provider=provider,
                **{f"deleted_{table}": rows for table, rows in deleted.items()},
            )
            return True
    logger.info(
        "Detached source purge out of time, continues in the next run",
        data_source_id=str(source_id),
        provider=provider,
        **{f"deleted_{table}": rows for table, rows in deleted.items()},
    )
    return False
