"""Celery task for processing full-payload (webhook_stream) provider push events.

A single shared task handles all webhook_stream providers (Garmin, Suunto, …).
The provider-specific logic lives in each provider's WebhookHandler.process_payload;
this task is a thin async wrapper providing acks_late and retry guarantees.

Queue and retry policy are configured per-provider at the call site (send_task with queue= kwarg).
"""

from math import ceil
from random import randint
from typing import Any

from celery import Task, shared_task
from kombu.exceptions import OperationalError
from psycopg.errors import ForeignKeyViolation
from redis import RedisError

from app.config import settings
from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.integrations.redis_client import LockBusyError
from app.schemas.sync_status import SyncStatus
from app.services import sync_status_service
from app.services.providers.api_client import rate_limit_retries
from app.services.providers.factory import ProviderFactory
from app.services.providers.google_health.webhook_handler import GoogleWebhookHandler
from app.services.providers.google_health.webhook_window import GoogleWebhookWindowStore
from app.services.providers.sync_247_result import error_code_of
from app.services.providers.templates.base_webhook_handler import BaseWebhookHandler
from app.utils.exceptions import (
    INTEGRITY_ERRORS,
    REAUTH_REQUIRED,
    AppError,
    ProviderError,
    ProviderRateLimitError,
    ReauthRequiredError,
    describe_integrity_error,
    integrity_violation,
    is_provider_state_error,
    is_unique_violation,
)
from app.utils.logging_setup import describe_error
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

# Upstream 4xx where retrying can't recover the object. 429 (rate limit) is excluded,
# it benefits from a retry; a 401 never gets here, it is a ProviderConnectionError.
_NONRETRIABLE_UPSTREAM_STATUSES = frozenset({400, 403, 404, 410, 422})

# Providers whose webhook deliveries are surfaced in the sync log via this task.
# Garmin self-reports sync status from its own handler/backfill, so it is excluded
# here to avoid duplicate run entries.
_SYNC_LOG_PROVIDERS = frozenset({"oura", "strava", "polar", "whoop", "suunto", "google_health"})

# process_payload "status" values that mean data was actually persisted.
_SAVED_STATUSES = frozenset({"processed", "saved", "accepted", "deleted", "success"})


def _extract_item_count(result: dict[str, Any]) -> int | None:
    """Best-effort count of records persisted, across provider result shapes."""
    for key in ("records_saved", "saved_count", "items_processed", "processed_count", "record_count"):
        value = result.get(key)
        if isinstance(value, int):
            return value
    saved = result.get("saved")
    if isinstance(saved, int):
        return saved
    if isinstance(saved, dict):
        return sum(v for v in saved.values() if isinstance(v, int))
    return None


def _extract_breakdown(result: dict[str, Any], count: Any) -> dict[str, int] | None:
    """New-vs-updated split, derived from WriteCounts carried on the count or the saved dict."""
    inserted = getattr(count, "inserted", None)
    updated = getattr(count, "updated", None)
    if inserted is None and updated is None:
        saved = result.get("saved")
        if isinstance(saved, dict):
            members = [v for v in saved.values() if hasattr(v, "inserted")]
            if members:
                inserted = sum(v.inserted for v in members)
                updated = sum(v.updated for v in members)
    if inserted is None and updated is None:
        inserted = result.get("records_inserted")
        updated = result.get("records_updated")
    if inserted is None and updated is None:
        return None
    return {"inserted": inserted or 0, "updated": updated or 0}


def _emit_final_failure(
    provider_name: str, handler: BaseWebhookHandler | None, provider_user_id: str | None, exc: Exception
) -> None:
    """Record a delivery that ran out of retries as FAILED"""
    if handler is None or not provider_user_id:
        return
    try:
        with SessionLocal() as db:
            connection = handler.find_connection(db, str(provider_user_id))
        if connection:
            _emit_webhook_sync_status(
                provider_name,
                {"status": "error", "error": error_code_of(exc), "user_id": str(connection.user_id)},
            )
    except Exception as emit_exc:  # pragma: no cover - sync log must never break processing
        logger.debug("Failed to emit final webhook failure", provider=provider_name, error=describe_error(emit_exc))


def _emit_webhook_sync_status(provider_name: str, result: Any) -> None:
    """Record a webhook delivery in the sync log (best-effort, never raises).

    Saves and errors become full run entries; ignored / duplicate / no-op
    deliveries are recorded as SKIPPED so the UI can filter them out.
    Deliveries that never resolved to a user (invalid payload, user_not_found)
    are skipped entirely — there is no user to attribute the run to.

    Providers that batch several notifications into one payload (Google Health)
    return per-item ``results``; buffered items are reported by the coalesced
    fetch instead, and other items may belong to different users.
    """
    if provider_name not in _SYNC_LOG_PROVIDERS or not isinstance(result, dict):
        return
    results = result.get("results")
    if isinstance(results, list):
        for item in results:
            _emit_webhook_result(provider_name, item)
        return
    _emit_webhook_result(provider_name, result)


def _emit_webhook_result(provider_name: str, result: Any) -> None:
    """Record one webhook delivery result in the sync log (best-effort, never raises)."""
    try:
        if not isinstance(result, dict):
            return
        raw_user_id = result.get("user_id")
        if not raw_user_id:
            return
        user_id = str(raw_user_id)

        status_str = str(result.get("status") or "").lower()
        if status_str == "coalesced":
            return
        count = _extract_item_count(result)
        descriptor = result.get("data_type") or result.get("event_type") or ""

        breakdown = _extract_breakdown(result, count)

        if status_str == "error":
            sync_status_service.emit_webhook_delivered(
                user_id,
                provider_name,
                status=SyncStatus.FAILED,
                error=str(result.get("error") or "unknown"),
                message=f"webhook {descriptor}".strip(),
            )
        elif status_str in _SAVED_STATUSES and (count or 0) > 0:
            # Prefer the new/updated split so an upsert-in-place reads as
            # "0 new, 3 updated" rather than looking like freshly arrived data.
            detail = f"{breakdown['inserted']} new, {breakdown['updated']} updated" if breakdown else descriptor
            sync_status_service.emit_webhook_delivered(
                user_id,
                provider_name,
                status=SyncStatus.SUCCESS,
                items_processed=count,
                message=f"webhook {detail}".strip(),
                metadata=breakdown,
            )
        else:
            # processed-but-no-data, ignored, duplicate, unknown_event_type, …
            reason = result.get("reason") or (descriptor if status_str in _SAVED_STATUSES else status_str)
            sync_status_service.emit_webhook_delivered(
                user_id,
                provider_name,
                status=SyncStatus.SKIPPED,
                items_processed=count,
                message=f"skipped: {reason}".strip(),
                metadata=breakdown,
            )
    except Exception as exc:  # pragma: no cover - sync log must never break processing
        logger.debug("Failed to emit webhook sync status", provider=provider_name, exc_info=exc)


def _is_client_error(exc: Exception) -> bool:
    """A 4xx domain error or an FK violation from our own writes (the user was deleted meanwhile): the same
    payload fails the same way on retry, so drop it like an upstream 4xx. A duplicate is a race that a retry
    resolves; a NOT NULL or CHECK violation is our bug and fails the task."""
    if isinstance(exc, INTEGRITY_ERRORS):
        return isinstance(integrity_violation(exc), ForeignKeyViolation)
    return isinstance(exc, AppError) and exc.is_client_error


def _error_attributes(exc: Exception) -> dict[str, str]:
    """What failed, never str(exc) or a traceback: an IntegrityError's message carries the payload's values."""
    if isinstance(exc, INTEGRITY_ERRORS):
        violation_type, constraint = describe_integrity_error(exc)
        return {"error_type": violation_type, "constraint": str(constraint)}
    return {"error_type": type(exc).__name__, "error": describe_error(exc)}


@shared_task(
    name=CeleryTask.PROCESS_WEBHOOK_PUSH,
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=3,
    default_retry_delay=30,
)
def process_webhook_push(
    self: Task, provider_name: str, payload: dict[str, Any], request_trace_id: str
) -> dict[str, Any]:
    """Process a full-payload webhook push event for any webhook_stream provider.

    Uses ProviderFactory to resolve the provider's WebhookHandler, then calls
    process_payload() with a fresh DB session. Retries up to 3 times on
    unexpected infrastructure errors.
    """
    handler = None
    provider_user_id: str | None = None
    try:
        strategy = ProviderFactory().get_provider(provider_name)
        handler = strategy.webhooks
        if handler is None:
            raise ValueError(f"Provider '{provider_name}' has no webhook handler")
        provider_user_id = handler.extract_user_id(payload)
        with SessionLocal() as db:
            result = handler.process_payload(db, payload, request_trace_id)
            # Bulk sample/score writes defer their commit to the caller, so closing the
            # session without this would silently discard them.
            db.commit()
        _emit_webhook_sync_status(provider_name, result)
        return result
    except ValueError as exc:
        # Configuration error (unknown provider, missing handler) — retrying won't help.
        logger.error(
            "Webhook push task aborted — configuration error",
            provider=provider_name,
            trace_id=request_trace_id,
            provider_user_id=provider_user_id,
            error=describe_error(exc),
        )
        raise
    except ReauthRequiredError as exc:
        # The grant is dead (and already revoked): no retry can fetch anything until the
        # user reconnects, so fail the delivery instead of retrying it.
        logger.warning(
            "Webhook push task failed - reconnection required",
            provider=provider_name,
            trace_id=request_trace_id,
            provider_user_id=provider_user_id,
            error=describe_error(exc),
        )
        result = {"status": "error", "error": REAUTH_REQUIRED, "user_id": str(exc.user_id)}
        _emit_webhook_sync_status(provider_name, result)
        return result
    except LockBusyError as exc:
        # Nothing is broken: wait as long as the error says, which outlasts the lock.
        logger.warning(
            "Webhook push task waits for a lock",
            provider=provider_name,
            trace_id=request_trace_id,
            provider_user_id=provider_user_id,
            error=describe_error(exc),
            attempt=self.request.retries,
            max_retries=self.max_retries,
        )
        if self.request.retries >= self.max_retries:
            _emit_final_failure(provider_name, handler, provider_user_id, exc)
        raise self.retry(exc=exc, countdown=exc.retry_after)
    except ProviderError as exc:
        # Non-retriable upstream 4xx (deleted/unqueryable object): ack so the task
        # drops instead of retrying forever. 5xx, 429 and no response fall through to retry.
        # A rejected token is a ProviderConnectionError, dropped below like any client error.
        if exc.upstream_status in _NONRETRIABLE_UPSTREAM_STATUSES:
            # A request the provider rejected (400, 422) is most likely our bug: alert on it.
            logger.warning(
                "Webhook push task skipped — upstream non-retriable response",
                exc_info=exc if exc.request_rejected else None,
                alert=exc.request_rejected,
                provider=provider_name,
                trace_id=request_trace_id,
                provider_user_id=provider_user_id,
                upstream_status=exc.upstream_status,
                error=describe_error(exc),
            )
            return {
                "status": "skipped",
                "reason": "upstream_non_retriable",
                "upstream_status": exc.upstream_status,
            }
        if self.request.retries >= self.max_retries:
            # The payload is lost now. CeleryIntegration reports the error re-raised below, but
            # drops a provider's answer about the user's state (a throttle), so alert on that here.
            logger.warning(
                "Webhook push task failed upstream, giving up",
                exc_info=exc,
                alert=is_provider_state_error(exc),
                provider=provider_name,
                trace_id=request_trace_id,
                provider_user_id=provider_user_id,
                upstream_status=exc.upstream_status,
                attempt=self.request.retries,
            )
            _emit_final_failure(provider_name, handler, provider_user_id, exc)
        else:
            logger.warning(
                "Webhook push task failed, scheduling retry",
                provider=provider_name,
                trace_id=request_trace_id,
                provider_user_id=provider_user_id,
                upstream_status=exc.upstream_status,
                error=describe_error(exc),
                attempt=self.request.retries,
                max_retries=self.max_retries,
            )
        raise self.retry(exc=exc)
    except Exception as exc:
        if _is_client_error(exc):
            logger.warning(
                "Webhook push task skipped — non-retriable error",
                provider=provider_name,
                trace_id=request_trace_id,
                provider_user_id=provider_user_id,
                **_error_attributes(exc),
            )
            _emit_final_failure(provider_name, handler, provider_user_id, exc)
            return {"status": "skipped", "reason": "non_retriable", "error_type": type(exc).__name__}
        if isinstance(exc, INTEGRITY_ERRORS) and not is_unique_violation(exc):
            # Our bug, and the same payload violates the constraint again on every retry:
            # fail now, CeleryIntegration reports the raised exception to Sentry.
            logger.error(
                "Webhook push task failed — constraint violation",
                provider=provider_name,
                trace_id=request_trace_id,
                provider_user_id=provider_user_id,
                **_error_attributes(exc),
            )
            _emit_final_failure(provider_name, handler, provider_user_id, exc)
            raise
        logger.error(
            "Webhook push task failed, scheduling retry",
            provider=provider_name,
            trace_id=request_trace_id,
            provider_user_id=provider_user_id,
            **_error_attributes(exc),
            attempt=self.request.retries,
            max_retries=self.max_retries,
        )
        if self.request.retries >= self.max_retries:
            _emit_final_failure(provider_name, handler, provider_user_id, exc)
        raise self.retry(exc=exc)


def _google_retry_countdown(error: ProviderRateLimitError, attempt: int) -> int:
    if error.retry_after is not None:
        return ceil(error.retry_after)
    cap = settings.google_health_webhook_max_backoff_seconds
    upper = min(cap, max(1, settings.google_health_webhook_coalesce_seconds) * 2 ** min(attempt, cap.bit_length()))
    return randint(ceil(upper / 2), upper)


@shared_task(
    name=CeleryTask.PROCESS_GOOGLE_COALESCED_WEBHOOK,
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=3,
    default_retry_delay=30,
)
def process_google_coalesced_webhook(
    self: Task, user_id: str, data_type: str, generation: str, attempt: int = 0
) -> dict[str, Any]:
    store = GoogleWebhookWindowStore(user_id, data_type)
    try:
        window = store.take(generation, self.request.id)
    except (RedisError, OSError) as exc:
        raise self.retry(exc=exc)
    if window is None:
        return {"status": "skipped", "reason": "empty_window"}

    error: Exception | None = None
    result: dict[str, Any] = {}
    try:
        strategy = ProviderFactory().get_provider("google_health")
        handler = strategy.webhooks
        if not isinstance(handler, GoogleWebhookHandler):
            raise ValueError("Google Health webhook handler not configured")
        with SessionLocal() as db, rate_limit_retries(0):
            result = handler.execute_coalesced_window(db, user_id, data_type, window)
    except Exception as exc:
        error = exc

    retry_window = None
    countdown = settings.google_health_webhook_coalesce_seconds
    if isinstance(error, ProviderRateLimitError):
        if attempt < settings.google_health_webhook_max_rate_limit_retries:
            retry_window = window
            countdown = _google_retry_countdown(error, attempt)
        elif error.retry_after is not None:
            countdown = max(countdown, ceil(error.retry_after))
    try:
        if isinstance(error, ProviderRateLimitError) and error.retry_after is not None:
            store.cool_down(error.retry_after)
        next_generation = store.finish(generation, countdown, retry_window)
        if next_generation is not None:
            try:
                store.schedule(next_generation, countdown, attempt + 1 if retry_window is not None else 0)
            except (OperationalError, RedisError, OSError):
                store.unscheduled(next_generation)
                raise
            if retry_window is not None:
                return {"status": "rescheduled", "data_type": data_type}
    except (OperationalError, RedisError, OSError) as exc:
        logger.error("Could not schedule the pending Google webhook window", exc_info=exc, provider="google_health")

    if error is not None:
        result = GoogleWebhookHandler.failed_fetch(user_id, data_type, window.trace_id, error)
    _emit_webhook_sync_status("google_health", result)
    return result
