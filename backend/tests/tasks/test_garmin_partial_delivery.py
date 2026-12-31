"""A database error while saving a Garmin delivery costs only the records it hit, and those are retried.

These tests commit for real: inside the ``db`` fixture's savepoints a COMMIT on an aborted transaction raises,
while PostgreSQL turns the real one into a rollback without an error.
"""

import random
from collections.abc import Callable, Generator
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pytest
from celery.exceptions import Retry
from psycopg.errors import ForeignKeyViolation, NotNullViolation
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import Engine, delete, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.constants.celery_tasks import CeleryTask
from app.integrations.celery.tasks.webhook_push_task import process_webhook_push
from app.models import DataSource, EventRecord, ProviderPriority, SeriesSample, User, UserConnection, WorkoutDetails
from app.repositories import UserConnectionRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository, WriteCounts
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.services.event_record_service import event_record_service
from app.services.fit_parser import FitParseResult
from app.services.providers.garmin.webhook_handler import IMPORT_MARKER_KEY, RETRY_PROFILES_KEY, RETRY_RECEIVED_AT_KEY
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
        self.users: list[str] = []
        self.user_id = self.connect()
        self.marked: list[tuple[str, str]] = []
        self.retried: dict[str, Any] | None = None
        self.retried_profiles: dict[str, Any] | None = None
        self.received_at: float | None = None

    def connect(self, garmin_user_id: str | None = None) -> UUID:
        """A profile linked to the Garmin account (a second one shares it), or to another account."""
        user_id = uuid4()
        with self.sessions.begin() as db:
            db.add(User(id=user_id, created_at=NOW))
            db.flush()
            db.add(
                UserConnection(
                    id=uuid4(),
                    user_id=user_id,
                    provider="garmin",
                    provider_user_id=garmin_user_id or self.garmin_user_id,
                    status=ConnectionStatus.ACTIVE,
                    access_token="token",
                    updated_at=NOW,
                )
            )
        self.users.append(str(user_id))
        return user_id

    def disconnect(self) -> None:
        with self.sessions.begin() as db:
            db.execute(delete(User).where(User.id.in_(self.users)))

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
        """The task's result, or None when it asked for a retry (``self.retried`` is then its payload).

        ``self.retried_profiles`` is the part of that payload that names the profiles to save it for.
        """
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

        self.retried = self.retried_profiles = self.received_at = None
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
                self.retried = dict(args[1])
                self.retried_profiles = self.retried.pop(RETRY_PROFILES_KEY)
                self.received_at = self.retried.pop(RETRY_RECEIVED_AT_KEY)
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

    def retry(self) -> dict[str, Any] | None:
        """Run the retry the last run asked for."""
        assert self.retried is not None
        markers = {RETRY_PROFILES_KEY: self.retried_profiles, RETRY_RECEIVED_AT_KEY: self.received_at}
        return self.run({**self.retried, **markers})

    def steps(self, user_id: UUID | None = None) -> list[int]:
        with self.sessions() as db:
            query = (
                select(SeriesSample.value)
                .join(DataSource, SeriesSample.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(user_id or self.user_id))
                .where(SeriesSample.series_type_definition_id == get_series_type_id(SeriesType.steps))
            )
            return [int(value) for value in db.scalars(query)]

    def step_windows(self) -> list[int | None]:
        with self.sessions() as db:
            query = (
                select(SeriesSample.window_seconds)
                .join(DataSource, SeriesSample.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(self.user_id))
                .where(SeriesSample.series_type_definition_id == get_series_type_id(SeriesType.steps))
            )
            return list(db.scalars(query))

    def activities(self) -> set[str | None]:
        with self.sessions() as db:
            query = (
                select(EventRecord.external_id)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(self.user_id))
            )
            return set(db.scalars(query))

    def segments(self, user_id: UUID | None = None) -> list[Any]:
        """The laps of each stored workout that has some."""
        with self.sessions() as db:
            query = (
                select(WorkoutDetails.segments)
                .join(EventRecord, EventRecord.id == WorkoutDetails.record_id)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .where(DataSource.user_id == str(user_id or self.user_id))
            )
            return [segments for segments in db.scalars(query) if segments]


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

    result = garmin.retry()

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

    garmin.retry()

    assert garmin.stored(linked) == {"hrv"}
    assert garmin.marked == [(str(garmin.user_id), "hrv"), (str(linked), "hrv")]


def test_linked_profiles_that_both_fail_share_one_retry(garmin: Garmin) -> None:
    linked = garmin.connect()
    payload = _delivery(garmin.garmin_user_id, "hrv")

    garmin.run(payload, "hrv")

    assert garmin.retried == payload
    assert garmin.retried_profiles is not None
    assert set(garmin.retried_profiles["hrv"][garmin.garmin_user_id]) == {str(garmin.user_id), str(linked)}

    garmin.retry()

    assert garmin.stored() == garmin.stored(linked) == {"hrv"}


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


def test_an_activity_whose_connection_lookup_failed_is_retried(garmin: Garmin) -> None:
    first, second = _activity(garmin.garmin_user_id, 1001), _activity(garmin.garmin_user_id, 1002)
    lookup = UserConnectionRepository.get_all_by_provider_user_id
    calls = 0

    def fail_first(repo: UserConnectionRepository, db: Session, provider: str, provider_user_id: str) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            _statement_timeout(db)
        return lookup(repo, db, provider, provider_user_id)

    with patch.object(UserConnectionRepository, "get_all_by_provider_user_id", autospec=True, side_effect=fail_first):
        garmin.run({"activities": [first, second]})

    assert garmin.activities() == {"1002"}
    assert garmin.retried == {"activities": [first]}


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

        garmin.retry()

    assert len(garmin.activities()) == 1
    announced.assert_called_once()


def _epoch(garmin_user_id: str, activity_type: str, steps: int, active: int, duration: int = 900) -> dict[str, Any]:
    return {
        "userId": garmin_user_id,
        "summaryId": f"epoch-{activity_type}",
        "activityType": activity_type,
        "startTimeInSeconds": 1768290000,
        "startTimeOffsetInSeconds": 0,
        "durationInSeconds": duration,
        "activeTimeInSeconds": active,
        "steps": steps,
    }


@pytest.mark.parametrize("fail", [_statement_timeout, _lost_connection], ids=["timeout", "lost-connection"])
def test_the_retry_of_a_full_epoch_slot_keeps_the_earlier_epochs(
    garmin: Garmin, fail: Callable[[Session], None]
) -> None:
    """The epochs of an earlier request are only in Redis, so they must outlive a failed save."""
    garmin.run({"epochs": [_epoch(garmin.garmin_user_id, "WALKING", 420, 600)]})
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run({"epochs": [_epoch(garmin.garmin_user_id, "RUNNING", 300, 300)]}, "epochs", fail)
    assert garmin.steps() == [420]

    garmin.retry()

    assert garmin.steps() == [720]


@pytest.mark.parametrize("same_account", [True, False], ids=["linked-profile", "other-account"])
def test_the_retry_leaves_the_profiles_that_were_saved_alone(garmin: Garmin, same_account: bool) -> None:
    """They would announce the same data again."""
    other_account = garmin.garmin_user_id if same_account else f"garmin-{uuid4()}"
    other = garmin.connect(other_account)
    accounts = dict.fromkeys([garmin.garmin_user_id, other_account])
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600) for account in accounts]})
    second = [_epoch(account, "RUNNING", 300, 300) for account in accounts]

    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run({"epochs": second}, "epochs", user_id=other)
        assert (garmin.steps(), garmin.steps(other)) == ([720], [420])
        assert garmin.retried == {"epochs": [e for e in second if e["userId"] == other_account]}
        assert garmin.retried_profiles == {"epochs": {other_account: [str(other)]}}

        # The retry fails too, first in the save and then in the lookup, and still names the same profile
        retry = {**garmin.retried, RETRY_PROFILES_KEY: garmin.retried_profiles}
        garmin.run(retry, "epochs", user_id=other)
        assert {**(garmin.retried or {}), RETRY_PROFILES_KEY: garmin.retried_profiles} == retry
        with patch.object(
            UserConnectionRepository,
            "get_all_by_provider_user_id",
            autospec=True,
            side_effect=lambda _repo, db, *_: _statement_timeout(db),
        ):
            garmin.run(retry)
        assert {**(garmin.retried or {}), RETRY_PROFILES_KEY: garmin.retried_profiles} == retry

    garmin.retry()

    assert (garmin.steps(), garmin.steps(other)) == ([720], [720])


@pytest.mark.parametrize("failing", ["activities", "activityDetails"])
def test_a_workout_file_waits_for_its_workout(garmin: Garmin, failing: str) -> None:
    """Its laps are stored on the workout: saved before the workout is, they are lost without an error."""
    other_account = f"garmin-{uuid4()}"
    other = garmin.connect(other_account)
    accounts = {garmin.garmin_user_id: 1001, other_account: 1002}
    workouts = [_activity(account, activity_id) for account, activity_id in accounts.items()]
    files = [
        {
            "userId": account,
            "activityId": activity_id,
            "fileType": "FIT",
            "callbackURL": "https://apis.garmin.com/wellness-api/rest/activityFile?id=1",
        }
        for account, activity_id in accounts.items()
    ]
    payload = {
        failing: workouts if failing == "activities" else [{"userId": w["userId"], "summary": w} for w in workouts],
        "activityFiles": files,
    }
    segments = [{"kind": "lap", "index": 0}]

    def fail(user_id: Any, db: Session) -> None:
        if str(user_id) == str(garmin.user_id):
            _statement_timeout(db)

    push, bulk = GarminWorkouts.process_push_activities, event_record_service.bulk_create

    def push_activities(workouts: GarminWorkouts, db: Session, activities: list[Any], user_id: UUID) -> list[UUID]:
        fail(user_id, db)
        return push(workouts, db=db, activities=activities, user_id=user_id)

    def bulk_create(db: Session, records: list[Any]) -> dict[UUID, UUID]:
        fail(records[0].user_id, db)
        return bulk(db, records)

    with (
        patch(f"{DATA_MODULE}.download_binary_content", return_value=b"fit"),
        patch(f"{DATA_MODULE}.store_fit_file"),
        patch(f"{DATA_MODULE}.parse_fit_file", return_value=FitParseResult(segments=segments, samples=[])),
    ):
        with (
            patch.object(GarminWorkouts, "process_push_activities", autospec=True, side_effect=push_activities),
            patch.object(event_record_service, "bulk_create", side_effect=bulk_create),
        ):
            garmin.run(payload)

        assert (garmin.segments(), garmin.segments(other)) == ([], [segments])
        assert garmin.retried == {failing: payload[failing][:1], "activityFiles": files[:1]}
        assert (str(garmin.user_id), "activityFiles") not in garmin.marked

        assert garmin.retry() is not None

    assert (garmin.segments(), garmin.segments(other)) == ([segments], [segments])


def test_a_workout_that_no_retry_can_store_does_not_hold_its_file(garmin: Garmin) -> None:
    gone = IntegrityError("INSERT ...", {}, ForeignKeyViolation("user is gone"))
    account = garmin.garmin_user_id
    payload = {
        "activityDetails": [{"userId": account, "summary": _activity(account, 1001)}],
        "activityFiles": [{"userId": account, "activityId": 1001, "fileType": "TCX", "callbackURL": "https://x"}],
    }

    with patch.object(event_record_service, "bulk_create", side_effect=gone):
        assert garmin.run(payload) is not None


def test_a_workout_that_keeps_failing_holds_no_other_file(garmin: Garmin) -> None:
    """The files of the workouts that are stored must not be lost with it when the retries run out."""
    linked = garmin.connect()
    account = garmin.garmin_user_id
    workouts = [_activity(account, 1001), _activity(account, 1002)]
    files = [
        {
            "userId": account,
            "activityId": w["activityId"],
            "fileType": "FIT",
            "callbackURL": "https://apis.garmin.com/f",
        }
        for w in workouts
    ]
    segments = [{"kind": "lap", "index": 0}]
    push = GarminWorkouts.process_push_activities

    def fail_one(workouts: GarminWorkouts, db: Session, activities: list[Any], user_id: UUID) -> list[UUID]:
        if activities[0].activityId == 1001 and str(user_id) == str(garmin.user_id):
            _statement_timeout(db)
        return push(workouts, db=db, activities=activities, user_id=user_id)

    with (
        patch(f"{DATA_MODULE}.download_binary_content", return_value=b"fit"),
        patch(f"{DATA_MODULE}.store_fit_file"),
        patch(f"{DATA_MODULE}.parse_fit_file", return_value=FitParseResult(segments=segments, samples=[])),
    ):
        with patch.object(GarminWorkouts, "process_push_activities", autospec=True, side_effect=fail_one):
            garmin.run({"activities": workouts, "activityFiles": files})

        assert (garmin.segments(), garmin.segments(linked)) == ([segments], [segments, segments])
        assert garmin.retried == {"activities": workouts[:1], "activityFiles": files[:1]}
        assert garmin.retried_profiles == {"activityFiles": {account: [str(garmin.user_id)]}}

        garmin.retry()

    assert garmin.segments() == [segments, segments]


def test_a_stored_workout_gets_its_laps_although_its_details_fail(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    workout = _activity(account, 1001)
    garmin.run({"activities": [workout]})
    segments = [{"kind": "lap", "index": 0}]

    with (
        patch(f"{DATA_MODULE}.download_binary_content", return_value=b"fit"),
        patch(f"{DATA_MODULE}.store_fit_file"),
        patch(f"{DATA_MODULE}.parse_fit_file", return_value=FitParseResult(segments=segments, samples=[])),
        patch.object(event_record_service, "bulk_create", side_effect=lambda db, _records: _statement_timeout(db)),
    ):
        details = [{"userId": account, "summary": workout}]
        file = {"userId": account, "activityId": 1001, "fileType": "FIT", "callbackURL": "https://apis.garmin.com/f"}
        garmin.run({"activityDetails": details, "activityFiles": [file]})

    assert garmin.retried == {"activityDetails": details}
    assert garmin.segments() == [segments]


@pytest.mark.parametrize("filled_by", ["later-push", "failed-push"])
def test_a_retry_does_not_lower_an_epoch_slot_that_was_filled_meanwhile(garmin: Garmin, filled_by: str) -> None:
    account = garmin.garmin_user_id
    walking = {"epochs": [_epoch(account, "WALKING", 420, 600)]}
    running = {"epochs": [_epoch(account, "RUNNING", 300, 300)]}
    failing, other = (walking, running) if filled_by == "later-push" else (running, walking)
    if filled_by == "failed-push":
        garmin.run(walking)
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run(failing, "epochs")
    failed = garmin.retried, garmin.retried_profiles, garmin.received_at

    garmin.run(other)
    assert garmin.steps() == [720]

    garmin.retried, garmin.retried_profiles, garmin.received_at = failed
    assert garmin.retry() is not None

    assert garmin.steps() == [720]


def test_a_retry_that_fills_an_epoch_slot_alone_is_stored(garmin: Garmin) -> None:
    """It may be a correction that failed before it reached Redis, after an earlier push filled the slot."""
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 900)]})
    correction = {"epochs": [_epoch(account, "WALKING", 500, 900)]}
    with patch.object(
        UserConnectionRepository,
        "get_all_by_provider_user_id",
        autospec=True,
        side_effect=lambda _repo, db, *_: _statement_timeout(db),
    ):
        garmin.run(correction)

    garmin.retry()

    assert garmin.steps() == [500]


def test_a_retry_keeps_the_newer_epoch_of_a_slot_that_is_not_full(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600)]}, "epochs")
    failed = garmin.retried, garmin.retried_profiles, garmin.received_at
    garmin.run({"epochs": [_epoch(account, "WALKING", 450, 650)]})

    garmin.retried, garmin.retried_profiles, garmin.received_at = failed
    garmin.retry()

    assert garmin.steps() == [450]


def test_a_retry_after_a_failed_lookup_does_not_lower_a_filled_epoch_slot(garmin: Garmin) -> None:
    """No profile was read yet, so the retry names none."""
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600), _epoch(account, "RUNNING", 300, 300)]})
    with patch.object(
        UserConnectionRepository,
        "get_all_by_provider_user_id",
        autospec=True,
        side_effect=lambda _repo, db, *_: _statement_timeout(db),
    ):
        garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600)]})
    assert garmin.retried_profiles == {}

    garmin.retry()

    assert garmin.steps() == [720]


@pytest.mark.parametrize("failures", [1, 2])
def test_a_workout_stored_without_its_details_keeps_its_file(garmin: Garmin, failures: int) -> None:
    """The laps go on the details row, which is saved after the workout has committed."""
    account = garmin.garmin_user_id
    workout = _activity(account, 1001)
    file = {"userId": account, "activityId": 1001, "fileType": "FIT", "callbackURL": "https://apis.garmin.com/f"}
    segments = [{"kind": "lap", "index": 0}]

    with (
        patch(f"{DATA_MODULE}.download_binary_content", return_value=b"fit"),
        patch(f"{DATA_MODULE}.store_fit_file"),
        patch(f"{DATA_MODULE}.parse_fit_file", return_value=FitParseResult(segments=segments, samples=[])),
    ):
        with patch.object(
            event_record_service, "create_detail", side_effect=lambda db, _detail: _statement_timeout(db)
        ):
            garmin.run({"activities": [workout], "activityFiles": [file]})
            for _ in range(failures - 1):
                garmin.retry()
        assert garmin.activities() == {"1001"}
        assert garmin.retried == {"activities": [workout], "activityFiles": [file]}

        garmin.retry()

    assert garmin.segments() == [segments]


@pytest.mark.parametrize("attempts", [1, 2])
def test_a_correction_that_never_reached_redis_replaces_the_older_epoch(garmin: Garmin, attempts: int) -> None:
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600)]})
    with patch.object(
        UserConnectionRepository,
        "get_all_by_provider_user_id",
        autospec=True,
        side_effect=lambda _repo, db, *_: _statement_timeout(db),
    ):
        garmin.run({"epochs": [_epoch(account, "WALKING", 450, 600)]})
        received_at = garmin.received_at
        for _ in range(attempts - 1):
            garmin.retry()
    assert garmin.received_at == received_at

    garmin.retry()

    assert garmin.steps() == [450]


@pytest.mark.parametrize("violation_first", [True, False])
def test_a_constraint_violation_does_not_stop_the_other_profiles(garmin: Garmin, violation_first: bool) -> None:
    garmin.connect()
    workout = _activity(garmin.garmin_user_id, 1001)
    push = GarminWorkouts.process_push_activities
    failed: list[str] = []

    def fail(workouts: GarminWorkouts, db: Session, activities: list[Any], user_id: UUID) -> list[UUID]:
        failed.append(str(user_id))
        if (len(failed) == 1) is violation_first:
            raise IntegrityError("INSERT", {}, NotNullViolation())
        _statement_timeout(db)
        return push(workouts, db=db, activities=activities, user_id=user_id)

    with patch.object(GarminWorkouts, "process_push_activities", autospec=True, side_effect=fail):
        garmin.run({"activities": [workout]})

    assert sorted(failed) == sorted(garmin.users)
    assert garmin.retried == {"activities": [workout]}

    garmin.retry()

    assert garmin.activities() == {"1001"}


def test_an_activity_with_a_constraint_violation_fails_the_task(garmin: Garmin) -> None:
    violation = IntegrityError("INSERT ...", {}, NotNullViolation("our bug"))

    with (
        patch.object(GarminWorkouts, "process_push_activities", autospec=True, side_effect=violation),
        pytest.raises(Exception, match="Not saved: activities") as failure,
    ):
        garmin.run({"activities": [_activity(garmin.garmin_user_id, 1001)]})

    assert failure.value.__cause__ is violation


def test_a_part_of_a_stored_epoch_slot_sent_again_keeps_the_other_types(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600), _epoch(account, "RUNNING", 300, 300)]})

    garmin.run({"epochs": [_epoch(account, "WALKING", 450, 600)]})

    assert garmin.steps() == [750]


def test_a_failed_correction_of_a_part_of_a_stored_epoch_slot_is_retried(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600), _epoch(account, "RUNNING", 300, 300)]})
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run({"epochs": [_epoch(account, "WALKING", 450, 600)]}, "epochs")
    assert garmin.steps() == [720]

    garmin.retry()

    assert garmin.steps() == [750]


def test_an_epoch_type_that_a_newer_full_slot_no_longer_has_is_not_counted(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600), _epoch(account, "RUNNING", 300, 300)]})

    garmin.run({"epochs": [_epoch(account, "WALKING", 500, 500)]})
    garmin.run({"epochs": [_epoch(account, "CYCLING", 10, 400)]})

    assert garmin.steps() == [510]


def test_a_newer_slot_synced_midway_replaces_the_types_it_no_longer_has(garmin: Garmin) -> None:
    """Its active times add up to its own duration, so it is whole although it covers less than 900 seconds."""
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600), _epoch(account, "RUNNING", 300, 300)]})

    garmin.run({"epochs": [_epoch(account, "WALKING", 500, 600, duration=600)]})

    assert garmin.steps() == [500]


def test_an_older_retry_keeps_the_length_of_the_newer_slot(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    with patch.dict(SERIES, {"epochs": SeriesType.steps}):
        garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600, duration=600)]}, "epochs")
    retried, markers = garmin.retried, {RETRY_RECEIVED_AT_KEY: garmin.received_at}
    garmin.run({"epochs": [_epoch(account, "WALKING", 500, 900)]})

    garmin.run({**retried, **markers})

    assert (garmin.steps(), garmin.step_windows()) == ([500], [900])


def test_the_parts_of_a_slot_synced_midway_are_joined(garmin: Garmin) -> None:
    account = garmin.garmin_user_id
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 400, duration=600)]})

    garmin.run({"epochs": [_epoch(account, "RUNNING", 300, 200, duration=600)]})

    assert garmin.steps() == [720]


def test_a_redis_error_after_the_save_does_not_lower_the_epoch_sum(garmin: Garmin) -> None:
    """It is not a database error, so the whole delivery runs again although it is stored."""
    account = garmin.garmin_user_id
    running = {"epochs": [_epoch(account, "RUNNING", 300, 300)]}
    garmin.run({"epochs": [_epoch(account, "WALKING", 420, 600)]})
    with (
        patch(f"{HANDLER_MODULE}.mark_type_success", side_effect=RedisConnectionError("gone")),
        pytest.raises(AssertionError, match="the whole delivery would be retried"),
    ):
        garmin.run(running)

    garmin.run(running)

    assert garmin.steps() == [720]


@pytest.mark.parametrize("seed", range(12))
def test_the_last_version_of_an_epoch_slot_wins_in_any_order_of_failures_and_retries(garmin: Garmin, seed: int) -> None:
    rng = random.Random(seed)
    account = garmin.garmin_user_id
    waiting: list[dict[str, Any]] = []
    total = duration = 0

    def attempt(payload: dict[str, Any]) -> None:
        failure = rng.choice(["none", "save", "lookup"])
        if failure != "lookup":
            with patch.dict(SERIES, {"epochs": SeriesType.steps}):
                garmin.run(payload, "epochs" if failure == "save" else None)
        else:
            with patch.object(
                UserConnectionRepository,
                "get_all_by_provider_user_id",
                autospec=True,
                side_effect=lambda _repo, db, *_: _statement_timeout(db),
            ):
                garmin.run(payload)
        if garmin.retried is not None:
            markers = {RETRY_PROFILES_KEY: garmin.retried_profiles, RETRY_RECEIVED_AT_KEY: garmin.received_at}
            waiting.append({**garmin.retried, **markers})

    for _ in range(3):
        types = rng.sample(["WALKING", "RUNNING", "CYCLING", "SEDENTARY"], rng.randint(1, 3))
        duration = rng.choice([400, 600, 900])  # below 900: synced in the middle of the slot
        cuts = sorted(rng.sample(range(100, duration, 100), len(types) - 1))
        active = [end - start for start, end in zip([0, *cuts], [*cuts, duration])]
        epochs = [_epoch(account, kind, rng.randint(1, 500), secs, duration) for kind, secs in zip(types, active)]
        total = sum(epoch["steps"] for epoch in epochs)
        split = rng.randint(1, len(epochs))
        for part in filter(None, (epochs[:split], epochs[split:])):
            attempt({"epochs": part})
            if waiting and rng.random() < 0.5:
                attempt(waiting.pop(rng.randrange(len(waiting))))
    while waiting:
        attempt(waiting.pop(rng.randrange(len(waiting))))

    assert (garmin.steps(), garmin.step_windows()) == ([total], [duration])
