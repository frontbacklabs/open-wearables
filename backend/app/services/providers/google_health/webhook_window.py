from collections.abc import Callable
from datetime import datetime
from typing import cast
from uuid import uuid4

from celery import current_app as celery_app
from pydantic import BaseModel
from redis import WatchError

from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.integrations.redis_client import get_redis_client

_EXPIRY_GRACE_SECONDS = 15 * 60


class GoogleWebhookWindow(BaseModel):
    start: datetime
    end: datetime
    provider_user_id: str
    trace_id: str
    count: int = 1

    def merge(self, other: "GoogleWebhookWindow") -> "GoogleWebhookWindow":
        return self.model_copy(
            update={
                "start": min(self.start, other.start),
                "end": max(self.end, other.end),
                "count": self.count + other.count,
            }
        )


class _PendingWindow(BaseModel):
    generation: str
    window: GoogleWebhookWindow | None
    claimed: bool = False


class GoogleWebhookWindowStore:
    def __init__(self, user_id: str, data_type: str) -> None:
        self.user_id = user_id
        self.data_type = data_type
        self.key = f"google_health:webhook_coalesce:{user_id}:{data_type}"

    def _update[T](
        self,
        update: Callable[[_PendingWindow | None], tuple[_PendingWindow | None, T]],
        countdown: int = 0,
    ) -> T:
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
                    elif (
                        current is not None and new.generation == current.generation and new.claimed == current.claimed
                    ):
                        pipe.set(self.key, new.model_dump_json(), keepttl=True)
                    else:
                        pipe.set(self.key, new.model_dump_json(), ex=countdown + _EXPIRY_GRACE_SECONDS)
                    pipe.execute()
                    return result
                except WatchError:
                    if attempt == 7:
                        raise
            raise AssertionError("unreachable")

    def merge(self, window: GoogleWebhookWindow, countdown: int) -> str | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow, str | None]:
            if current is None:
                generation = uuid4().hex
                return _PendingWindow(generation=generation, window=window), generation
            merged = current.window.merge(window) if current.window is not None else window
            return current.model_copy(update={"window": merged}), None

        return self._update(update, countdown)

    def take(self, generation: str) -> GoogleWebhookWindow | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, GoogleWebhookWindow | None]:
            if current is None or current.generation != generation or current.claimed or current.window is None:
                return current, None
            # Retain ownership of the key while fetching: new arrivals wait here rather than starting a
            # second fetch that could bypass a Retry-After from this one.
            return _PendingWindow(generation=generation, window=None, claimed=True), current.window

        return self._update(update)

    def finish(self, generation: str, countdown: int, retry: GoogleWebhookWindow | None) -> str | None:
        def update(current: _PendingWindow | None) -> tuple[_PendingWindow | None, str | None]:
            if current is None or current.generation != generation or not current.claimed:
                return current, None
            window = current.window
            if retry is not None:
                window = retry.merge(window) if window is not None else retry
            if window is None:
                return None, None
            new_generation = uuid4().hex
            return _PendingWindow(generation=new_generation, window=window), new_generation

        return self._update(update, countdown)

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
