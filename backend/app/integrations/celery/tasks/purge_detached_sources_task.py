"""Erases the data sources whose owner asked for deletion (fork)."""

from celery import shared_task

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.integrations import redis_lock
from app.services import detached_source_purge

_LOCK_KEY = "purge_detached_sources:lock"
# Work per run; the task then queues the next one, so no single run holds a worker for long.
_BUDGET_SECONDS = 240
# Outlives the budget and the last batch, so it only runs out on a worker that died.
_LOCK_TTL_SECONDS = 600


@shared_task(name=CeleryTask.PURGE_DETACHED_SOURCES)
def purge_detached_sources() -> dict[str, bool | str]:
    """Purge for a few minutes, then queue the next run if work remains.

    Queued after each detach, and every 10 minutes by beat in case that was lost. The lock only keeps runs from
    piling up; overlapping ones are safe, as each batch locks its source and skips one that is locked.
    """
    token = redis_lock.acquire(_LOCK_KEY, _LOCK_TTL_SECONDS)
    if token is None:
        return {"skipped": "previous_run_in_progress"}
    try:
        with SessionLocal() as db:
            finished = detached_source_purge.purge_detached_sources(db, _BUDGET_SECONDS)
    finally:
        redis_lock.release(_LOCK_KEY, token)
    if not finished:
        detached_source_purge.schedule_detached_purge(countdown=5)
    return {"finished": finished}
