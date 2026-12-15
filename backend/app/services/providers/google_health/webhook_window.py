from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from math import ceil
from typing import cast
from uuid import uuid4

from celery import current_app as celery_app
from pydantic import BaseModel
from redis import WatchError

from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.integrations.redis_client import get_redis_client
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

# A scheduled window whose task has not claimed it this long after its countdown, or a claim this old,
# is presumed lost (failed publish, dead worker): the next notification adopts it and schedules a new task.
_STALE_AFTER = timedelta(minutes=15)
# How long a lost window waits in Redis for a notification to adopt it.
_RETENTION = timedelta(days=1)


class GoogleWebhookWindow(BaseModel):
    start: datetime
    end: datetime
    provider_user_id: str
    trace_id: str
    count: int = 1

    def merge(self, other: "GoogleWebhookWindow | None") -> "GoogleWebhookWindow":
        if other is None:
            return self
        return self.model_copy(
            update={
                "start": min(self.start, other.start),
                "end": max(self.end, other.end),
                "count": self.count + other.count,
            }
        )


def _union(*windows: GoogleWebhookWindow | None) -> GoogleWebhookWindow | None:
    result: GoogleWebhookWindow | None = None
    for window in windows:
        if window is not None:
            result = window.merge(result)
    return result


class _PendingWindow(BaseModel):
    generation: str
    window: GoogleWebhookWindow | None
    claimed: bool = False
    recoveries: int = 0
    # The window the claiming task is fetching, kept until it finishes so a lost claim can be re-adopted.
    inflight: GoogleWebhookWindow | None = None
    claimant: str | None = None
    stale_at: datetime


class GoogleWebhookWindowStore:
    def __init__(self, user_id: str, data_type: str) -> None:
        self.user_id = user_id
        self.data_type = data_type
        self.key = f"google_health:webhook_coalesce:{user_id}:{data_type}"
        self.cooldown_key = f"google_health:webhook_cooldown:{user_id}:{data_type}"

    def _update[T](self, update: Callable[[_PendingWindow | None], tuple[_PendingWindow | None, T]]) -> T:
        with get_redis_client().pipeline() as pipe:
            for attempt in range(8):
                try:
                    pipe.watch(self.key)
                    raw = cast("str | None", pipe.get(self.key))
                    current = _PendingWindow.model_validate_json(raw) if raw is not None else None
                    new, result = update(current)
                    if new is current:
                        return result
                    pipe.multi()
                    if new is None:
                        pipe.delete(self.key)
                    else:
                        ttl = max(timedelta(0), new.stale_at - datetime.now(timezone.utc)) + _RETENTION
                        pipe.set(self.key, new.model_dump_json(), ex=ceil(ttl.total_seconds()))
                    pipe.execute()
                    return result
                except WatchError:
                    if attempt == 7:
                        raise
            raise AssertionError("unreachable")

    def cool_down(self, seconds: float) -> None:
        """Hold every fetch of this data type off until Google's Retry-After deadline has passed."""
        milliseconds = ceil(seconds * 1000)
        if milliseconds > 0:
            get_redis_client().set(self.cooldown_key, "1", px=milliseconds)

    def _remaining_cooldown(self) -> int:
        remaining = get_redis_client().pttl(self.cooldown_key)
        return ceil(remaining / 1000) if remaining > 0 else 0

    def _recover(self, current: _PendingWindow) -> tuple[GoogleWebhookWindow | None, int]:
        # A failed publish never started a fetch. Carry its budget through rescheduling.
        if current.inflight is None:
            return current.window, current.recoveries
        if current.recoveries:
            logger.error(
                "Dropping Google webhook window after repeated lost fetches",
                provider="google_health",
                user_id=self.user_id,
                data_type=self.data_type,
                span_hours=(current.inflight.end - current.inflight.start).total_seconds() / 3600,
                recoveries=current.recoveries,
            )
            return current.window, 0
        return _union(current.inflight, current.window), 1

    def merge(self, window: GoogleWebhookWindow, countdown: int) -> tuple[str, int] | None:
        """Buffer the window; return the generation and countdown to schedule when no live task covers it."""
        countdown = max(countdown, self._remaining_cooldown())

        def update(current: _PendingWindow | None) -> tuple[_PendingWindow, tuple[str, int] | None]:
            now = datetime.now(timezone.utc)
            if current is not None and current.stale_at > now:
                return current.model_copy(update={"window": window.merge(current.window)}), None
            previous, recoveries = self._recover(current) if current is not None else (None, 0)
            generation = uuid4().hex
            pending = _PendingWindow(
                generation=generation,
                window=window.merge(previous),
                recoveries=recoveries,
                stale_at=now + timedelta(seconds=countdown) + _STALE_AFTER,
            )
            return pending, (generation, countdown)

        return self._update(update)

    def take(self, generation: str, claimant: str | None = None) -> GoogleWebhookWindow | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, GoogleWebhookWindow | None]:
            if current is None or current.generation != generation:
                return current, None
            # A redelivery of the claiming task (its worker died) re-takes its own claim.
            redelivered = current.claimed and claimant is not None and current.claimant == claimant
            if current.claimed and not redelivered:
                return current, None
            window, recoveries = self._recover(current)
            if window is None:
                return None, None
            # Retain ownership of the key while fetching: new arrivals wait here rather than starting a
            # second fetch that could bypass a Retry-After from this one.
            claim = _PendingWindow(
                generation=generation,
                window=None,
                claimed=True,
                recoveries=recoveries,
                inflight=window,
                claimant=claimant,
                stale_at=datetime.now(timezone.utc) + _STALE_AFTER,
            )
            return claim, window

        return self._update(update)

    def finish(self, generation: str, countdown: int, retry: GoogleWebhookWindow | None) -> str | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, str | None]:
            if current is None or current.generation != generation or not current.claimed:
                return current, None
            window = _union(retry, current.window)
            if window is None:
                return None, None
            new_generation = uuid4().hex
            pending = _PendingWindow(
                generation=new_generation,
                recoveries=current.recoveries if retry is not None else 0,
                window=window,
                stale_at=datetime.now(timezone.utc) + timedelta(seconds=countdown) + _STALE_AFTER,
            )
            return pending, new_generation

        return self._update(update)

    def unscheduled(self, generation: str) -> None:
        """Keep a window whose task could not be published, for the next notification to adopt and schedule."""

        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, None]:
            if current is None or current.generation != generation or current.claimed:
                return current, None
            return current.model_copy(update={"stale_at": datetime.now(timezone.utc)}), None

        return self._update(update)

    def cancel(self, generation: str) -> GoogleWebhookWindow | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, GoogleWebhookWindow | None]:
            if current is None or current.generation != generation or current.claimed:
                return current, None
            return None, current.window

        return self._update(update)

    def schedule(self, generation: str, countdown: int, attempt: int = 0) -> None:
        celery_app.send_task(
            CeleryTask.PROCESS_GOOGLE_COALESCED_WEBHOOK,
            args=[self.user_id, self.data_type, generation, attempt],
            countdown=countdown,
            queue=CeleryQueue.WEBHOOK_SYNC,
        )
