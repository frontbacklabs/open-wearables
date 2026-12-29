"""A database error while saving a Garmin delivery costs only the records it hit, and those are retried.

These tests commit for real: inside the ``db`` fixture's savepoints a COMMIT on an aborted transaction raises,
while PostgreSQL turns the real one into a rollback without an error.
"""

from collections.abc import Callable, Generator
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pytest
from celery.exceptions import Retry
from psycopg.errors import ForeignKeyViolation, NotNullViolation
from sqlalchemy import Engine, delete, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.constants.celery_tasks import CeleryTask
from app.integrations.celery.tasks.webhook_push_task import process_webhook_push
from app.integrations.redis_client import get_redis_client
from app.models import DataSource, EventRecord, ProviderPriority, SeriesSample, User, UserConnection
from app.repositories import UserConnectionRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository, WriteCounts
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.services.providers.garmin.webhook_handler import IMPORT_MARKER_KEY
from app.services.providers.garmin.workouts import GarminWorkouts

TASK_MODULE = "app.integrations.celery.tasks.webhook_push_task"
HANDLER_MODULE = "app.services.providers.garmin.webhook_handler"
DATA_MODULE = "app.services.providers.garmin.data_247"
NOW = datetime(2026, 1, 13, tzinfo=timezone.utc)

# In the order the handler saves them.
SERIES = {
    "hrv": SeriesType.heart_rate_variability_rmssd,
    "allDayRespiration": SeriesType.respiratory_rate,
    "pulseox": SeriesType.oxygen_saturation,
}
VALUES = {
    "hrv": {"hrvValues": {"300": 32, "600": 24}},
    "allDayRespiration": {"timeOffsetEpochToBreaths": {"0": 14.0, "60": 15.0}},
    "pulseox": {"timeOffsetSpo2Values": {"0": 95, "60": 96}},
}


def _delivery(garmin_user_id: str, *types: str) -> dict[str, Any]:
    return {
        data_type: [
            {
                "userId": garmin_user_id,
                "summaryId": f"{data_type}-1",
                "calendarDate": "2026-01-13",
                "startTimeInSeconds": 1768290000,
                "durationInSeconds": 900,
                "startTimeOffsetInSeconds": 0,
                **VALUES[data_type],
            }
        ]
        for data_type in types
    }


def _activity(garmin_user_id: str, activity_id: int) -> dict[str, Any]:
    return {
        "userId": garmin_user_id,
        "summaryId": str(activity_id),
        "activityId": activity_id,
        "activityName": "Test Run",
        "activityType": "RUNNING",
        "startTimeInSeconds": 1768290000 + activity_id * 7200,
        "durationInSeconds": 3600,
    }


def _statement_timeout(db: Session) -> None:
    db.execute(text("SET LOCAL statement_timeout = 20"))
    db.execute(text("SELECT pg_sleep(5)"))


def _lost_connection(db: Session) -> None:
    db.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))


def _raises(error: Exception) -> Callable[[Session], None]:
    def fail(_db: Session) -> None:
        raise error

    return fail


class Garmin:
    """Runs the worker task on real sessions, with one save made to fail."""

    def __init__(self, sessions: sessionmaker[Session], celery: MagicMock) -> None:
        self.sessions = sessions
        self.celery = celery
        self.garmin_user_id = f"garmin-{uuid4()}"
        self.user_id = self.connect()
        self.marked: list[tuple[str, str]] = []
        self.retried: dict[str, Any] | None = None

    def connect(self) -> UUID:
        """A profile linked to the Garmin account; a second one shares it."""
        user_id = uuid4()
        with self.sessions.begin() as db:
            db.add(User(id=user_id, created_at=NOW))
            db.flush()
            db.add(
                UserConnection(
                    id=uuid4(),
                    user_id=user_id,
                    provider="garmin",
                    provider_user_id=self.garmin_user_id,
                    status=ConnectionStatus.ACTIVE,
                    access_token="token",
                    updated_at=NOW,
                )
            )
        return user_id

    def disconnect(self) -> None:
        with self.sessions.begin() as db:
            owner = UserConnection.provider_user_id == self.garmin_user_id
            users = db.scalars(select(UserConnection.user_id).where(owner)).all()
            db.execute(delete(User).where(User.id.in_(users)))

    def mark(self, user_id: str, data_type: str) -> bool:
        new = (str(user_id), data_type) not in self.marked
        self.marked.append((str(user_id), data_type))
        return new

    def run(
        self,
        payload: dict[str, Any],
        failing: str | None = None,
        fail: Callable[[Session], None] = _statement_timeout,
        *,
        user_id: UUID | None = None,
        swallow: bool = False,
    ) -> dict[str, Any] | None:
        """The task's result, or None when it asked for a retry (``self.retried`` is then its payload)."""
        bulk_create = DataPointSeriesRepository.bulk_create

        def save(repo: DataPointSeriesRepository, db: Session, samples: list[Any]) -> WriteCounts:
            hit = failing is not None and samples[0].series_type == SERIES[failing]
            if hit and (user_id is None or str(samples[0].user_id) == str(user_id)):
                try:
                    fail(db)
                except DBAPIError:
                    if not swallow:
                        raise
                    return WriteCounts(len(samples), 0)
            return bulk_create(repo, db, samples)

        self.retried = None
        with (
            patch.object(DataPointSeriesRepository, "bulk_create", autospec=True, side_effect=save),
            patch.object(process_webhook_push, "retry", autospec=True, side_effect=Retry()) as retry,
        ):
            try:
                return process_webhook_push.run("garmin", payload, "trace-1")
            except Retry:
                args = retry.call_args.kwargs["args"]
                assert args is not None, "the whole delivery would be retried"
                assert (args[0], args[2]) == ("garmin", "trace-1")
                self.retried = args[1]
                return None

    def stored(self, user_id: UUID | None = None) -> set[str]:
        with self.sessions() as db:
            query = (
                select(SeriesSample.series_type_definition_id)
                .join(DataSource, SeriesSample.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(user_id or self.user_id))
            )
            type_ids = set(db.scalars(query))
        return {data_type for data_type, series in SERIES.items() if get_series_type_id(series) in type_ids}

    def activities(self) -> set[str | None]:
        with self.sessions() as db:
            query = (
                select(EventRecord.external_id)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(self.user_id))
            )
            return set(db.scalars(query))


@pytest.fixture
def garmin(engine: Engine) -> Generator[Garmin]:
    sessions = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    with sessions() as db:
        had_priority = db.query(ProviderPriority).filter_by(provider=ProviderName.GARMIN).first() is not None
    with (
        patch(f"{TASK_MODULE}.SessionLocal", sessions),
        patch(f"{HANDLER_MODULE}.celery_app") as celery,
        patch(f"{HANDLER_MODULE}.get_backfill_status") as status,
        patch(f"{HANDLER_MODULE}.mark_type_success") as mark,
    ):
        status.return_value = {"overall_status": "in_progress", "current_window": 0, "total_windows": 1}
        garmin = Garmin(sessions, celery)
        mark.side_effect = garmin.mark
        yield garmin
        garmin.disconnect()
    if not had_priority:
        # The first save ranks Garmin, which would change how later tests in this database pick a source
        with sessions.begin() as db:
            db.execute(delete(ProviderPriority).where(ProviderPriority.provider == ProviderName.GARMIN))


@pytest.mark.parametrize("fail", [_statement_timeout, _lost_connection], ids=["timeout", "lost-connection"])
@pytest.mark.parametrize("failing", list(SERIES))
def test_a_failed_type_is_retried_alone(garmin: Garmin, failing: str, fail: Callable[[Session], None]) -> None:
    payload = _delivery(garmin.garmin_user_id, *SERIES)
    others = set(SERIES) - {failing}

    garmin.run(payload, failing, fail)

    assert garmin.stored() == others
    assert garmin.retried == {failing: payload[failing]}
    assert {data_type for _, data_type in garmin.marked} == others

    result = garmin.run(garmin.retried)

    assert result is not None
    assert result["errors"] == []
    assert garmin.stored() == set(SERIES)
    assert {data_type for _, data_type in garmin.marked} == set(SERIES)


def test_the_only_type_of_a_delivery_is_retried(garmin: Garmin) -> None:
    payload = _delivery(garmin.garmin_user_id, "hrv")

    garmin.run(payload, "hrv")

    assert garmin.retried == payload
    assert garmin.marked == []


def test_an_error_caught_below_the_handler_is_not_a_success(garmin: Garmin) -> None:
    """Provider code that catches a failed write leaves an aborted transaction, which COMMIT rolls back silently."""
    payload = _delivery(garmin.garmin_user_id, *SERIES)

    garmin.run(payload, "pulseox", swallow=True)

    assert garmin.stored() == {"hrv", "allDayRespiration"}
    assert garmin.retried == {"pulseox": payload["pulseox"]}
    assert "pulseox" not in {data_type for _, data_type in garmin.marked}


def test_the_backfill_goes_on_after_the_types_that_were_saved(garmin: Garmin) -> None:
    """The retry finds them already marked, so it can't chain the next type for them."""
    garmin.run(_delivery(garmin.garmin_user_id, *SERIES), "pulseox")

    garmin.celery.send_task.assert_called_once_with(
        CeleryTask.GARMIN_TRIGGER_NEXT_PENDING_TYPE, args=[str(garmin.user_id)]
    )


def test_a_linked_profile_keeps_its_records(garmin: Garmin) -> None:
    linked = garmin.connect()

    garmin.run(_delivery(garmin.garmin_user_id, "hrv"), "hrv", user_id=linked)

    assert garmin.stored() == {"hrv"}
    assert garmin.stored(linked) == set()
    assert garmin.marked == [(str(garmin.user_id), "hrv")]
    assert garmin.retried is not None

    garmin.run(garmin.retried)

    assert garmin.stored(linked) == {"hrv"}


def test_a_retried_import_is_still_an_import(garmin: Garmin) -> None:
    payload = {**_delivery(garmin.garmin_user_id, "hrv", "pulseox"), IMPORT_MARKER_KEY: True}

    garmin.run(payload, "pulseox")

    assert garmin.retried == {"pulseox": payload["pulseox"], IMPORT_MARKER_KEY: True}
    assert garmin.marked == []


def test_a_failed_activity_is_retried_alone(garmin: Garmin) -> None:
    first, second, third = (_activity(garmin.garmin_user_id, n) for n in (1001, 1002, 1003))
    save = GarminWorkouts.process_push_activities

    def fail_second(workouts: GarminWorkouts, db: Session, activities: list[Any], user_id: UUID) -> list[UUID]:
        if activities[0].activityId == second["activityId"]:
            _statement_timeout(db)
        return save(workouts, db=db, activities=activities, user_id=user_id)

    with patch.object(GarminWorkouts, "process_push_activities", autospec=True, side_effect=fail_second):
        garmin.run({"activities": [first, second, third], **_delivery(garmin.garmin_user_id, "hrv")})

    assert garmin.activities() == {"1001", "1003"}
    assert garmin.stored() == {"hrv"}
    assert garmin.retried == {"activities": [second]}


def test_a_failed_connection_lookup_is_retried(garmin: Garmin) -> None:
    payload = _delivery(garmin.garmin_user_id, *SERIES)
    lookup = UserConnectionRepository.get_all_by_provider_user_id
    calls = 0

    def fail_second(repo: UserConnectionRepository, db: Session, provider: str, provider_user_id: str) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            _statement_timeout(db)
        return lookup(repo, db, provider, provider_user_id)

    with patch.object(UserConnectionRepository, "get_all_by_provider_user_id", autospec=True, side_effect=fail_second):
        garmin.run(payload)

    assert garmin.stored() == {"hrv", "pulseox"}
    assert garmin.retried == {"allDayRespiration": payload["allDayRespiration"]}


@pytest.mark.parametrize(
    ("event", "function"),
    [("userPermissionsChange", "process_user_permissions"), ("deregistrations", "process_deregistrations")],
)
def test_a_failed_lifecycle_event_is_retried_alone(garmin: Garmin, event: str, function: str) -> None:
    entries = [{"userId": garmin.garmin_user_id, "permissions": ["HEALTH_EXPORT"]}]
    payload = {**_delivery(garmin.garmin_user_id, "hrv"), event: entries}

    with patch(f"{HANDLER_MODULE}.{function}", autospec=True, side_effect=lambda db, *_: _statement_timeout(db)):
        garmin.run(payload)

    assert garmin.stored() == {"hrv"}
    assert garmin.retried == {event: entries}


def test_records_of_a_deleted_user_are_dropped(garmin: Garmin) -> None:
    gone = IntegrityError("INSERT ...", {}, ForeignKeyViolation("user is gone"))

    result = garmin.run(_delivery(garmin.garmin_user_id, *SERIES), "allDayRespiration", _raises(gone))

    assert result is not None
    assert len(result["errors"]) == 1
    assert garmin.stored() == {"hrv", "pulseox"}


def test_a_bug_in_one_type_is_reported_and_not_retried(garmin: Garmin) -> None:
    result = garmin.run(_delivery(garmin.garmin_user_id, *SERIES), "allDayRespiration", _raises(KeyError("x")))

    assert result is not None
    assert len(result["errors"]) == 1
    assert garmin.stored() == {"hrv", "pulseox"}


def test_a_constraint_violation_fails_the_task_after_the_rest_is_saved(garmin: Garmin) -> None:
    violation = IntegrityError("INSERT ...", {}, NotNullViolation("our bug"))

    with pytest.raises(Exception, match="Not saved: allDayRespiration") as failure:
        garmin.run(_delivery(garmin.garmin_user_id, *SERIES), "allDayRespiration", _raises(violation))

    assert failure.value.__cause__ is violation
    assert garmin.stored() == {"hrv", "pulseox"}


def test_a_night_that_was_not_stored_is_not_announced(garmin: Garmin) -> None:
    """Its scores fail after the night was written: the next type's commit must not send its event."""
    payload = _delivery(garmin.garmin_user_id, "hrv")
    payload["sleeps"] = [
        {
            "userId": garmin.garmin_user_id,
            "summaryId": "sleep-1",
            "calendarDate": "2026-01-13",
            "startTimeInSeconds": 1768260000,
            "durationInSeconds": 28800,
            "startTimeOffsetInSeconds": 0,
            "validation": "ENHANCED_FINAL",
            "overallSleepScore": {"value": 80, "qualifierKey": "GOOD"},
        }
    ]

    def fail(db: Session, _scores: list[Any]) -> int:
        _statement_timeout(db)
        return 0

    with (
        patch("app.services.event_record_service.svix_service.is_enabled", return_value=True),
        patch("app.services.event_record_service.on_sleep_created") as announced,
    ):
        with patch(f"{DATA_MODULE}.health_score_service.bulk_create", side_effect=fail) as scores:
            garmin.run(payload)

        scores.assert_called_once()
        assert garmin.stored() == {"hrv"}
        assert garmin.activities() == set()
        assert garmin.retried == {"sleeps": payload["sleeps"]}
        announced.assert_not_called()

        garmin.run(garmin.retried)

    assert len(garmin.activities()) == 1
    announced.assert_called_once()


def test_the_retry_of_a_full_epoch_slot_keeps_the_earlier_epochs(garmin: Garmin) -> None:
    """The epochs of an earlier request are only in Redis: a slot is dropped there once it is stored."""

    def epoch(activity_type: str, steps: int, active: int) -> dict[str, Any]:
        return {
            "epochs": [
                {
                    "userId": garmin.garmin_user_id,
                    "summaryId": f"epoch-{activity_type}",
                    "activityType": activity_type,
                    "startTimeInSeconds": 1768290000,
                    "startTimeOffsetInSeconds": 0,
                    "durationInSeconds": 900,
                    "activeTimeInSeconds": active,
                    "steps": steps,
                }
            ]
        }

    def steps() -> list[int]:
        with garmin.sessions() as db:
            query = (
                select(SeriesSample.value)
                .join(DataSource, SeriesSample.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(garmin.user_id))
                .where(SeriesSample.series_type_definition_id == get_series_type_id(SeriesType.steps))
            )
            return [int(value) for value in db.scalars(query)]

    garmin.run(epoch("WALKING", 420, 600))
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run(epoch("RUNNING", 300, 300), "epochs")
    assert garmin.retried is not None
    assert steps() == [420]

    garmin.run(garmin.retried)

    assert steps() == [720]
    assert get_redis_client().keys(f"garmin:epochs:{garmin.user_id}:*") == []
