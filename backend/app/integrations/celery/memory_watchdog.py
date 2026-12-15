"""Process-wide backstop for workers where prefork child recycling cannot help."""

import os
from pathlib import Path
from threading import Thread
from time import sleep, time
from typing import Any

from celery.platforms import EX_FAILURE, EX_OK
from celery.worker import state

from app.config import settings
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


def _memory_mb() -> int:
    try:
        return int(Path("/sys/fs/cgroup/memory.current").read_text()) // (1024 * 1024)
    except (OSError, ValueError):
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
        raise ValueError("Missing VmRSS")


def _active_tasks() -> list[dict[str, Any]]:
    # Celery records time_start as wall-clock seconds. Never serialize request arguments.
    now = time()
    try:
        requests = list(state.active_requests)
    except RuntimeError:
        # A task completed while we were iterating Celery's weak set.
        return []
    return [
        {
            "name": request.name,
            "id": request.id,
            "runtime_seconds": max(0, int(now - request.time_start)) if request.time_start is not None else None,
        }
        for request in requests
    ]


def _watch_memory(consumer: Any) -> None:
    soft = settings.worker_memory_soft_limit_mb
    hard = settings.worker_memory_hard_limit_mb
    draining = False
    while True:
        sleep(settings.worker_memory_check_interval_seconds)
        try:
            current = _memory_mb()
        except Exception:
            logger.warning("Could not sample worker memory")
            continue

        if hard and current >= hard:
            try:
                logger.critical("Worker memory hard limit reached", current_mb=current, limit_mb=hard)
            finally:
                # The threads pool can still be waiting for a runaway task during warm shutdown.
                os._exit(EX_FAILURE)

        if soft and current >= soft and not draining:
            draining = True
            try:
                logger.error(
                    "Worker memory soft limit reached", current_mb=current, limit_mb=soft, active_tasks=_active_tasks()
                )
                # Kombu cancellation belongs on the consumer loop, never the watchdog thread.
                if task_consumer := consumer.task_consumer:
                    consumer.call_soon(task_consumer.cancel)
            except Exception:
                logger.warning("Could not complete worker memory soft limit handling")
            finally:
                # Same warm shutdown flag as Celery's SIGTERM handler. Its normal
                # shutdown also cancels consumption if a reconnect lost the callback.
                state.should_stop = EX_OK  # ty: ignore[invalid-assignment]
            if not hard:
                return


def start_memory_watchdog(sender: Any, **kwargs: Any) -> None:
    if settings.worker_memory_soft_limit_mb or settings.worker_memory_hard_limit_mb:
        Thread(target=_watch_memory, args=(sender,), name="worker-memory-watchdog", daemon=True).start()
