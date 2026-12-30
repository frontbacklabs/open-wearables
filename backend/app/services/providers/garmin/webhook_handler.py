"""Garmin webhook handler.

Garmin delivers data inline (PUSH mode). ``dispatch()`` stores the raw
payload, enqueues a Celery task for async processing, and returns
``{"status": "accepted"}`` immediately so Garmin's 30-second timeout is
never exceeded.

PING (callbackURL-based) mode is not supported — those notifications are
ignored and the endpoint still returns 200 so Garmin stops retrying.

Authenticity
------------
  Garmin does not sign its notifications. The callback URL carries a token
  derived from ``SECRET_KEY`` (``app.utils.webhook_callback.callback_token``),
  which is the only credential. The operator prints the URL with
  ``scripts/garmin_webhook_url.py`` and sets it in the Garmin portal for every
  data type. The ``garmin-client-id`` header is public, so it only filters out
  requests meant for another Garmin app. Until operators have switched, URLs
  without the token are still accepted while
  ``GARMIN_ACCEPT_WEBHOOKS_WITHOUT_TOKEN`` is on.
"""

import json
import time
from typing import Any
from uuid import uuid4

from celery import current_app as celery_app
from fastapi import Request

from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.database import DbSession
from app.repositories import UserConnectionRepository
from app.services.providers.garmin.backfill_state import (
    get_backfill_status,
    get_trace_id,
    mark_type_success,
)
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.handlers.activities import process_activity_notification
from app.services.providers.garmin.handlers.lifecycle import (
    process_deregistrations,
    process_user_permissions,
)
from app.services.providers.garmin.handlers.wellness import process_wellness_items
from app.services.providers.garmin.oauth import GarminOAuth
from app.services.providers.garmin.workouts import GarminWorkouts
from app.services.providers.templates.base_webhook_handler import BaseWebhookHandler
from app.services.raw_payload_storage import store_raw_payload
from app.utils.exceptions import (
    InvalidInputError,
    UnsavedDeliveryError,
    WebhookVerificationError,
    is_client_error,
    is_constraint_violation,
    is_database_error,
)
from app.utils.logging_setup import describe_error
from app.utils.structured_logging import get_logger
from app.utils.webhook_callback import CALLBACK_TOKEN_PARAM, provider_webhook_url, redact_callback_url

logger = get_logger(__name__)


class _Unsaved:
    """The part of a delivery that database errors kept from being stored."""

    def __init__(self) -> None:
        self.payload: dict[str, Any] = {}
        #: ``RETRY_PROFILES_KEY``: per type and Garmin account, the profiles that are not stored
        self.profiles: dict[str, dict[str, list[str]]] = {}
        #: Workouts that the retry stores: Garmin account, activity id, user id (None: all of its profiles)
        self.workouts: set[tuple[str | None, str, str | None]] = set()
        self.cause: Exception | None = None

    def keep(self, data_type: str, items: list[dict[str, Any]], profiles: dict[str, list[str]] | None = None) -> None:
        """Put ``items`` in the retry, for ``profiles`` of their Garmin accounts (default: all of them)."""
        kept = self.payload.setdefault(data_type, [])
        known = {id(item) for item in kept}  # profiles linked to one account share its notifications
        kept.extend(item for item in items if id(item) not in known)
        for account in {item.get("userId") for item in items}:
            if profiles and account in profiles:
                self.profiles.setdefault(data_type, {}).setdefault(account, []).extend(profiles[account])

    def add(
        self,
        data_type: str,
        items: list[dict[str, Any]],
        error: Exception,
        profiles: dict[str, list[str]] | None = None,
    ) -> None:
        """Keep ``items`` for the retry, unless no retry can store them (a bug, or the user was deleted)."""
        if not is_database_error(error) or is_client_error(error):
            return
        # Storing an activity again is harmless, so its retry goes to all profiles
        self.keep(data_type, items, None if data_type == "activities" else profiles)
        if data_type in ("activities", "activityDetails") and not is_constraint_violation(error):
            for item in items:
                account, activity = item.get("userId"), item.get("summary") or item
                for user_id in (profiles or {}).get(account or "") or [None]:
                    self.workouts.add((account, str(activity.get("activityId")), user_id))
        # A violation fails the task for good, so an error that a retry can clear goes first
        if self.cause is None or (is_constraint_violation(self.cause) and not is_constraint_violation(error)):
            self.cause = error

    def has_workout(self, user_id: str, file: dict[str, Any]) -> bool:
        """Whether the retry stores the workout of this ``activityFiles`` notification."""
        account, activity_id = file.get("userId"), str(file.get("activityId"))
        return not self.workouts.isdisjoint({(account, activity_id, user_id), (account, activity_id, None)})


WELLNESS_TYPES: list[str] = [
    "dailies",
    "epochs",
    "sleeps",
    "bodyComps",
    "hrv",
    "stressDetails",
    "allDayRespiration",
    "pulseox",
    "healthSnapshot",
    "skinTemp",
    "moveIQActivities",
    "mct",
    "userMetrics",
    "bloodPressures",
    "activityDetails",
    "activityFiles",
]

#: Types the API-key import route accepts. Written out so a type added to the webhook is not opened to
#: imports unseen. ``activityFiles`` stays out because its ``callbackURL`` makes the worker download from
#: it, and lifecycle events (``deregistrations``, ``userPermissionsChange``) may come from Garmin only.
EXPORT_IMPORT_TYPES: frozenset[str] = frozenset(
    {
        "activities",
        "moveIQActivities",
        "sleeps",
        "hrv",
        "stressDetails",
        "allDayRespiration",
        "pulseox",
        "bloodPressures",
        "bodyComps",
        "userMetrics",
        "skinTemp",
        "healthSnapshot",
        "epochs",
        "mct",
        "dailies",
    }
)

#: Top-level payload key that tells the worker the records are an account import, not a Garmin push. Only
#: ``dispatch(is_import=True)`` sets it. It is not a task argument because API and worker deploy separately:
#: an old worker ignores an unknown payload key but fails on an extra argument.
IMPORT_MARKER_KEY = "_openWearablesImport"

#: Top-level payload key of a retry: per type and Garmin account, the profiles it saves for. The others are
#: stored, and storing them again could undo it: a full epoch slot is gone from Redis by then, so its sum would
#: be that of this delivery alone. Its presence marks a retry. Only ``process_payload`` sets it.
RETRY_PROFILES_KEY = "_openWearablesRetryProfiles"

#: Top-level payload key of a retry: when its first attempt started, so it can tell older epochs from newer ones.
RETRY_RECEIVED_AT_KEY = "_openWearablesRetryReceivedAt"
#: Keys only this handler may set; ``dispatch`` drops them from what arrives.
INTERNAL_KEYS = frozenset({IMPORT_MARKER_KEY, RETRY_PROFILES_KEY, RETRY_RECEIVED_AT_KEY})


#: Prints the full callback URL, token included. Run it in the backend directory or container.
WEBHOOK_URL_COMMAND = "uv run python scripts/garmin_webhook_url.py"

#: Setup guide, covering the webhook URL in the Garmin portal.
DOCS_URL = "https://openwearables.io/docs/providers/garmin-api-integration"


def webhook_url_hint() -> str:
    """The callback URL to set in the Garmin portal, with a placeholder for the token, and how to print it."""
    return f"{provider_webhook_url('garmin')}/<callback token> (print it with `{WEBHOOK_URL_COMMAND}` on the server)"


def report_rejected_webhook_url(request: Request) -> bool:
    """Log an error when a rejected request carries our ``garmin-client-id``, most likely Garmin on an old URL.

    Returns:
        Whether the error was logged.
    """
    expected = settings.garmin_client_id
    if not expected or request.headers.get("garmin-client-id") != expected:
        return False
    logger.error(
        "Rejected a Garmin webhook with our client ID but without the current callback token; "
        "a data type in the Garmin portal may still have an old URL (see docs)",
        provider="garmin",
        action="garmin_webhook_url_rejected",
        webhook_url=webhook_url_hint(),
        docs=DOCS_URL,
        path=redact_callback_url(request.url.path),
        client_host=request.client.host if request.client else None,
    )
    return True


class GarminWebhookHandler(BaseWebhookHandler):
    """Webhook handler for Garmin Health API push/ping events (authentication: see the module docstring)."""

    requires_callback_token = True

    def __init__(self, garmin_workouts: GarminWorkouts, garmin_247: Garmin247Data, oauth: GarminOAuth) -> None:
        super().__init__("garmin")
        self.garmin_workouts = garmin_workouts
        self.garmin_247 = garmin_247
        self.oauth = oauth
        self.connection_repo = UserConnectionRepository()

    def extract_user_id(self, payload: dict[str, Any]) -> str | None:
        """Garmin batches items under data-type keys; userId lives per item."""
        user_ids = {
            str(item["userId"])
            for items in payload.values()
            if isinstance(items, list)
            for item in items
            if isinstance(item, dict) and item.get("userId")
        }
        return ",".join(sorted(user_ids)) or None

    # ------------------------------------------------------------------
    # BaseWebhookHandler interface
    # ------------------------------------------------------------------

    def authenticate_callback(self, request: Request) -> None:
        """Check the token as the base class does (tokenless URLs pass while accepted), flag Garmin turned away."""
        if settings.garmin_accept_webhooks_without_token and CALLBACK_TOKEN_PARAM not in request.path_params:
            return
        try:
            super().authenticate_callback(request)
        except WebhookVerificationError:
            report_rejected_webhook_url(request)
            raise

    def verify_signature(self, request: Request, body: bytes) -> bool:
        """Check the ``garmin-client-id`` header, a noise filter only (see the module docstring)."""
        expected = settings.garmin_client_id
        if not expected:
            logger.error(
                "GARMIN_CLIENT_ID not configured; rejecting webhook",
                provider="garmin",
                action="webhook_signature_missing_secret",
            )
            return False

        provided = request.headers.get("garmin-client-id", "")
        if not provided:
            logger.warning(
                "Missing garmin-client-id header",
                provider="garmin",
                action="webhook_signature_invalid",
            )
            return False

        if not self._verify_token(expected, provided):
            logger.warning(
                "garmin-client-id header does not match configured value",
                provider="garmin",
                action="webhook_signature_invalid",
            )
            return False

        if CALLBACK_TOKEN_PARAM not in request.path_params:
            logger.warning(
                "Accepted a Garmin webhook on a URL without the callback token; set the token URL in the Garmin "
                "portal for every data type (see docs)",
                provider="garmin",
                action="garmin_webhook_without_token_accepted",
                webhook_url=webhook_url_hint(),
                docs=DOCS_URL,
                path=request.url.path,
            )
        return True

    def parse_payload(self, body: bytes) -> dict[str, Any]:
        try:
            return json.loads(body)
        except (json.JSONDecodeError, ValueError) as exc:
            raise InvalidInputError("Invalid JSON body") from exc

    def dispatch(self, db: DbSession, payload: dict[str, Any], *, is_import: bool = False) -> dict[str, Any]:
        """Accept the webhook and enqueue async processing.

        ``is_import`` marks the queued records as an account import (see ``process_payload``). A marker that
        arrives in ``payload`` itself is dropped, so a push cannot pass for an import or a retry.

        Returns ``{"status": "accepted"}`` immediately so Garmin's 30-second
        timeout is never exceeded. Actual processing runs in ``process_webhook_push``
        Celery task.
        """
        request_trace_id = str(uuid4())[:8]
        payload = {k: v for k, v in payload.items() if k not in INTERNAL_KEYS}

        item_counts = {k: len(v) if isinstance(v, list) else 1 for k, v in payload.items()}
        garmin_user_ids = list(
            {
                item.get("userId")
                for items in payload.values()
                if isinstance(items, list)
                for item in items
                if isinstance(item, dict) and item.get("userId")
            }
        )
        logger.info(
            "Received Garmin webhook",
            provider="garmin",
            trace_id=request_trace_id,
            item_counts=item_counts,
            garmin_user_ids=garmin_user_ids,
        )

        if is_import:
            payload[IMPORT_MARKER_KEY] = True

        store_raw_payload(source="webhook", provider="garmin", payload=payload, trace_id=request_trace_id)

        # garmin_sync is isolated from the default queue so high-volume live-push
        # events and backfill-chain tasks don't starve each other.
        task = celery_app.send_task(
            CeleryTask.PROCESS_WEBHOOK_PUSH, args=["garmin", payload, request_trace_id], queue=CeleryQueue.GARMIN_SYNC
        )
        logger.info(
            "Enqueued Garmin webhook processing task",
            provider="garmin",
            trace_id=request_trace_id,
            task_id=getattr(task, "id", None),
        )

        return {"status": "accepted"}

    def process_payload(self, db: DbSession, payload: dict[str, Any], trace_id: str) -> dict[str, Any]:
        """Process a Garmin PUSH payload synchronously.

        Called by the ``process_webhook_push`` Celery task with its own DB session.
        A database error costs only the records it hit: the rest is saved and reported first, then
        ``UnsavedDeliveryError`` hands the task the part to retry.

        An account import only saves records. It says nothing about what Garmin has delivered, so it leaves the
        backfill state and ``last_synced_at`` (where a reconnect starts its gap) alone.
        """
        is_import = payload.get(IMPORT_MARKER_KEY) is True
        errors: list[str] = []
        synced_user_ids: set[str] = set()
        users_with_new_success: set[str] = set()
        unsaved = _Unsaved()
        received_at: float = payload.get(RETRY_RECEIVED_AT_KEY) or time.time()

        # --- data processing ---------------------------------------------
        act_result = self._process_activities(
            db, payload, errors, synced_user_ids, users_with_new_success, trace_id, unsaved, is_import=is_import
        )
        well_result = self._process_wellness(
            db,
            payload,
            errors,
            synced_user_ids,
            users_with_new_success,
            trace_id,
            unsaved,
            is_import=is_import,
            received_at=received_at,
        )

        # --- commit + update last_synced_at ------------------------------
        db.commit()

        for uid in () if is_import else synced_user_ids:
            try:
                connection = self.connection_repo.get_active_connection(db, uid, "garmin")
                if connection:
                    self.connection_repo.update_last_synced_at(db, connection)
            except Exception:
                db.rollback()

        # --- build response ----------------------------------------------
        response: dict[str, Any] = {
            "processed": act_result["processed_count"],
            "saved": act_result["saved_count"],
            "errors": errors,
            "activities": act_result["details"],
            "wellness": well_result,
            "backfill_chained": [],
        }

        self._process_lifecycle_events(db, payload, response, trace_id, unsaved)
        if not is_import:
            response["backfill_chained"] = self._chain_backfills(users_with_new_success, trace_id)
        # Last: a type marked done above is not new to the retry, so only this run can chain the next one
        if unsaved.cause is not None:
            retry_payload = dict(unsaved.payload)
            retry_payload[RETRY_PROFILES_KEY] = unsaved.profiles
            retry_payload[RETRY_RECEIVED_AT_KEY] = received_at
            if is_import:
                retry_payload[IMPORT_MARKER_KEY] = True
            raise UnsavedDeliveryError(retry_payload, list(unsaved.payload), unsaved.cause) from unsaved.cause
        return response

    # ------------------------------------------------------------------
    # Private dispatch helpers
    # ------------------------------------------------------------------

    def _process_activities(
        self,
        db: DbSession,
        payload: dict[str, Any],
        errors: list[str],
        synced_user_ids: set[str],
        users_with_new_success: set[str],
        request_trace_id: str,
        unsaved: _Unsaved,
        *,
        is_import: bool,
    ) -> dict[str, Any]:
        processed_count = 0
        saved_count = 0
        details: list[dict[str, Any]] = []

        for notification in payload.get("activities", []):
            try:
                per_profile_results = process_activity_notification(
                    db, self.connection_repo, self.garmin_workouts, notification, request_trace_id
                )
            except Exception as e:
                if not is_database_error(e):
                    raise
                db.rollback()
                logger.error(
                    "Error saving activity",
                    provider="garmin",
                    trace_id=request_trace_id,
                    activity_id=notification.get("activityId"),
                    error=describe_error(e),
                )
                unsaved.add("activities", [notification], e)
                continue
            for result in per_profile_results:
                if error := result.pop("exception", None):
                    uid_str = result["internal_user_id"]
                    logger.error(
                        "Error saving activity",
                        provider="garmin",
                        trace_id=request_trace_id,
                        activity_id=notification.get("activityId"),
                        user_id=uid_str,
                        error=describe_error(error),
                    )
                    unsaved.add("activities", [notification], error, {notification["userId"]: [uid_str]})
            details.extend(per_profile_results)
            for result in per_profile_results:
                status = result.get("status")
                uid_str = result.get("internal_user_id")
                if status in ("saved", "fetched"):
                    processed_count += 1
                    if status == "saved":
                        saved_count += len(result.get("record_ids", []))
                    if uid_str:
                        synced_user_ids.add(uid_str)
                        if not is_import and mark_type_success(uid_str, "activities"):
                            users_with_new_success.add(uid_str)
                elif status == "duplicate":
                    if uid_str and not is_import and mark_type_success(uid_str, "activities"):
                        users_with_new_success.add(uid_str)
                elif status in ("error", "user_not_found"):
                    errors.append(result.get("error", "Unknown error"))

        return {"processed_count": processed_count, "saved_count": saved_count, "details": details}

    def _process_wellness(
        self,
        db: DbSession,
        payload: dict[str, Any],
        errors: list[str],
        synced_user_ids: set[str],
        users_with_new_success: set[str],
        request_trace_id: str,
        unsaved: _Unsaved,
        *,
        is_import: bool,
        received_at: float,
    ) -> dict[str, Any]:
        wellness_results: dict[str, Any] = {}

        for data_type in WELLNESS_TYPES:
            if not payload.get(data_type):
                continue

            items = payload[data_type]
            only_profiles = payload[RETRY_PROFILES_KEY].get(data_type, {}) if RETRY_PROFILES_KEY in payload else None

            def must_wait(user_id: str, item: dict[str, Any]) -> bool:
                """A file's laps and zones go on its workout's details, so it waits for the retry that stores them."""
                return unsaved.has_workout(user_id, item) and not self.garmin_247.has_workout_details(
                    db, user_id, str(item.get("activityId"))
                )

            logger.info(
                "Processing wellness notifications",
                provider="garmin",
                trace_id=request_trace_id,
                summary_type=data_type,
                count=len(items),
            )

            try:
                result = process_wellness_items(
                    db,
                    self.connection_repo,
                    self.garmin_247,
                    data_type,
                    items,
                    errors,
                    synced_user_ids,
                    request_trace_id,
                    only_profiles,
                    must_wait if data_type == "activityFiles" else None,
                    received_at,
                )
            except Exception as e:  # the connection lookup; a failed save is in ``failures``
                if not is_database_error(e):
                    raise
                db.rollback()
                unsaved.add(data_type, items, e, only_profiles)
                continue
            for user_id, user_items, error in result["failures"]:
                unsaved.add(data_type, user_items, error, {item["userId"]: [user_id] for item in user_items})
            for user_id, item in result["waiting"]:
                unsaved.keep(data_type, [item], {item["userId"]: [user_id]})
            wellness_results[data_type] = {"processed": result["processed"], "saved": result["saved"]}

            for uid_str in result.get("succeeded_users", []):
                if not is_import and mark_type_success(uid_str, data_type):
                    users_with_new_success.add(uid_str)

        return wellness_results

    def _process_lifecycle_events(
        self,
        db: DbSession,
        payload: dict[str, Any],
        response: dict[str, Any],
        request_trace_id: str,
        unsaved: _Unsaved,
    ) -> None:
        if "userPermissionsChange" in payload:
            try:
                response["userPermissionsChange"] = process_user_permissions(
                    db, self.connection_repo, payload["userPermissionsChange"], request_trace_id
                )
            except Exception as e:
                logger.error(
                    "Failed to process permission changes",
                    provider="garmin",
                    trace_id=request_trace_id,
                    error=describe_error(e),
                )
                db.rollback()
                unsaved.add("userPermissionsChange", payload["userPermissionsChange"], e)
                response["userPermissionsChange"] = {"updated": 0, "errors": [str(e)]}

        if "deregistrations" in payload:
            try:
                response["deregistrations"] = process_deregistrations(
                    db, self.connection_repo, self.oauth, payload["deregistrations"], request_trace_id
                )
            except Exception as e:
                logger.error(
                    "Failed to process deregistrations",
                    provider="garmin",
                    trace_id=request_trace_id,
                    error=describe_error(e),
                )
                db.rollback()
                unsaved.add("deregistrations", payload["deregistrations"], e)
                response["deregistrations"] = {"revoked": 0, "errors": [str(e)]}

    def _chain_backfills(self, users_with_new_success: set[str], request_trace_id: str) -> list[str]:
        backfill_triggered: list[str] = []
        for user_id_str in users_with_new_success:
            backfill_status = get_backfill_status(user_id_str)
            if backfill_status["overall_status"] in ("in_progress", "retry_in_progress"):
                trace_id = get_trace_id(user_id_str) or request_trace_id
                logger.info(
                    "Triggering next backfill",
                    provider="garmin",
                    trace_id=trace_id,
                    user_id=user_id_str,
                    current_window=backfill_status["current_window"],
                    total_windows=backfill_status["total_windows"],
                )
                celery_app.send_task(CeleryTask.GARMIN_TRIGGER_NEXT_PENDING_TYPE, args=[user_id_str])
                backfill_triggered.append(user_id_str)
        return backfill_triggered

    def supported_event_types(self) -> list[str]:
        return ["activities", *WELLNESS_TYPES, "userPermissionsChange", "deregistrations"]
