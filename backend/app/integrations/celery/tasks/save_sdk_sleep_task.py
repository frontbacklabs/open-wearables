from typing import Any

from celery import Task, shared_task
from redis.exceptions import LockError

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.schemas.providers.mobile_sdk import SyncRequest
from app.services.sdk.sleep_service import SLEEP_RETRY_SECONDS, handle_sleep_data
from app.services.sync_status_service import emit_data_changed
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


@shared_task(name=CeleryTask.SAVE_SDK_SLEEP, bind=True, max_retries=4)
def save_sdk_sleep(self: Task, request_json: str, user_id: str) -> dict[str, Any]:
    """Save the sleep of an upload whose user's sleep lock was busy, once the lock frees up."""
    request = SyncRequest.model_validate_json(request_json)
    saved = 0

    def count_saved() -> None:
        nonlocal saved
        saved += 1

    try:
        with SessionLocal() as db:
            handle_sleep_data(db, request, user_id, on_saved=count_saved)
    except LockError as exc:
        if self.request.retries >= (self.max_retries or 0):
            logger.error(
                "Sleep dropped: the sleep lock stayed busy",
                alert=True,
                provider=request.provider,
                sleep_count=len(request.data.sleep),
            )
            return {"status": "dropped", "sleep_count": len(request.data.sleep)}
        raise self.retry(exc=exc, countdown=SLEEP_RETRY_SECONDS * (self.request.retries + 2)) from exc
    finally:
        if saved:
            emit_data_changed(user_id, saved, source="maintenance", operation="save_sdk_sleep")
    return {"status": "saved", "sleep_count": len(request.data.sleep)}
