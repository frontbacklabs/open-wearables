"""Fork (FRO-12124): an Oura night is stored from all its sessions, in place of its stored copies."""

from contextlib import suppress
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock

import pytest
from celery.exceptions import Retry
from pytest_mock import MockerFixture
from redis.exceptions import LockNotOwnedError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.integrations.celery.tasks.webhook_push_task import process_webhook_push
from app.integrations.redis_client import get_redis_client
from app.models import EventRecord, EventRecordAggregate, HealthScore, SleepDetails, User
from app.schemas.enums import EventCategory, ProviderName, SeriesType, get_series_type_id
from app.schemas.providers.oura import OuraWebhookNotification
from app.services.event_record_service import event_record_service
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.strategy import OuraStrategy
from tests.factories import HealthScoreFactory, UserConnectionFactory, UserFactory

EVENING = datetime(2026, 3, 2, 22, tzinfo=timezone.utc)
Row = tuple[str | None, int, int, int | None, int | None, bool | None]


def at(minute: int) -> datetime:
    return EVENING + timedelta(minutes=minute)


def sent(sleep_id: str, start: int, end: int, *, kind: str = "long_sleep", latency: int = 60) -> dict[str, Any]:
    """An Oura session asleep all the time, half of it deep."""
    epochs = (end - start) // 5
    return {
        "id": sleep_id,
        "day": at(end).date().isoformat(),
        "type": kind,
        "bedtime_start": at(start).isoformat(),
        "bedtime_end": at(end).isoformat(),
        "time_in_bed": (end - start) * 60,
        "total_sleep_duration": (end - start) * 60,
        "latency": latency,
        "sleep_phase_5_min": "1" * (epochs // 2) + "2" * (epochs - epochs // 2),
    }


@pytest.fixture
def oura() -> Oura247Data:
    return OuraStrategy().data_247  # ty: ignore[invalid-explicit-return]


@pytest.fixture
def user(db: Session) -> User:
    created = UserFactory()
    db.commit()
    return created  # ty: ignore[invalid-explicit-return]


def store(db: Session, oura: Oura247Data, user: User, *sessions: dict[str, Any]) -> list[Row]:
    oura.save_sleep_data(db, str(user.id), oura.normalize_sleeps(list(sessions), str(user.id)))
    return nights(db)


def notify(db: Session, oura: Oura247Data, user: User, sleep_id: str) -> None:
    """Oura's webhook for one session."""
    handler = OuraStrategy().webhooks
    assert handler is not None
    handler.data_247 = oura  # ty: ignore[missing-attribute]
    notification = MagicMock(spec=OuraWebhookNotification, data_type="sleep", user_id="oura-user")
    handler._dispatch_data_type(db, sleep_id, notification, str(user.id), "trace")  # ty: ignore[missing-attribute]


def nights(db: Session) -> list[Row]:
    """Id, start, end, minutes asleep, minutes in bed and nap flag of every stored night."""
    db.expire_all()
    rows = db.execute(
        select(EventRecord, SleepDetails)
        .join(SleepDetails, SleepDetails.record_id == EventRecord.id)
        .where(EventRecord.category == EventCategory.SLEEP)
        .order_by(EventRecord.start_datetime)
    )
    return [
        (
            record.external_id,
            int((record.start_datetime - EVENING).total_seconds() // 60),
            int((record.end_datetime - EVENING).total_seconds() // 60),
            details.sleep_total_duration_minutes,
            details.sleep_time_in_bed_minutes,
            details.is_nap,
        )
        for record, details in rows
    ]


def stage_minutes(db: Session) -> float:
    stages = [s for details in db.scalars(select(SleepDetails)) for s in details.sleep_stages or []]
    spans = [(datetime.fromisoformat(s["start_time"]), datetime.fromisoformat(s["end_time"])) for s in stages]
    return sum((end - start).total_seconds() for start, end in spans) / 60


class TestSentAgain:
    def test_a_night_under_a_new_id_leaves_one_copy(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 400))
        for _ in range(3):
            assert store(db, oura, user, sent("b", 0, 380)) == [("b", 0, 380, 380, 380, False)]
        assert stage_minutes(db) == 380

    def test_the_same_night_twice_changes_nothing(self, db: Session, oura: Oura247Data, user: User) -> None:
        night = (sent("a", 0, 200), sent("b", 230, 480))
        first = store(db, oura, user, *night)
        assert first == [("b", 0, 480, 450, 450, False)]
        assert store(db, oura, user, *reversed(night)) == first
        assert stage_minutes(db) == 450

    def test_one_part_of_a_night_under_a_new_id(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 200), sent("b", 230, 480))
        assert store(db, oura, user, sent("c", 0, 150), sent("b", 230, 480)) == [("b", 0, 480, 400, 400, False)]

    def test_a_part_oura_removed_is_gone(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 200), sent("b", 230, 480))
        assert store(db, oura, user, sent("b", 230, 480)) == [("b", 230, 480, 250, 250, False)]

    def test_a_night_takes_in_the_nap_stored_before_it(self, db: Session, oura: Oura247Data, user: User) -> None:
        nap = sent("n", 0, 30, kind="sleep")
        assert store(db, oura, user, nap) == [("n", 0, 30, 30, 30, True)]
        assert store(db, oura, user, nap, sent("m", 60, 400)) == [("m", 0, 400, 370, 370, False)]

    def test_a_failed_save_keeps_the_stored_night(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        before = store(db, oura, user, sent("a", 0, 400))
        mocker.patch(
            "app.services.event_record_service.event_record_service._create_or_merge_sleep_inner",
            side_effect=RuntimeError,
        )
        assert store(db, oura, user, sent("b", 0, 380)) == before

    def test_a_failed_save_of_one_part_of_a_split_night_keeps_the_stored_night(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        before = store(db, oura, user, sent("evening", -120, 90), sent("night", 180, 540))
        write = event_record_service._create_or_merge_sleep_inner
        mocker.patch.object(
            event_record_service,
            "_create_or_merge_sleep_inner",
            side_effect=lambda *args, **kwargs: (
                write(*args, **kwargs) if args[2].external_id != "night" else (_ for _ in ()).throw(RuntimeError())
            ),
        )
        rows = store(db, oura, user, sent("evening", -120, 90), sent("night", 240, 540), sent("next", 1440, 1900))
        assert rows == [*before, ("next", 1440, 1900, 460, 460, False)]

    def test_a_session_that_moved_into_a_longer_one_leaves_no_old_copy(
        self, db: Session, oura: Oura247Data, user: User
    ) -> None:
        store(db, oura, user, sent("a", 0, 200))
        assert store(db, oura, user, sent("a", 600, 700), sent("b", 710, 1100)) == [("b", 600, 1100, 490, 490, False)]

    def test_a_split_night_keeps_its_record_and_announces_only_the_new_part(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        store(db, oura, user, sent("evening", -120, 90), sent("night", 180, 540))
        record_id = db.scalars(select(EventRecord.id)).one()
        announced = mocker.patch("app.services.event_record_service.on_sleep_created")
        store(db, oura, user, sent("evening", -120, 90), sent("night", 240, 540))
        ids = dict(db.execute(select(EventRecord.external_id, EventRecord.id)).tuples().all())
        assert ids["night"] == record_id
        assert [call.kwargs["record_id"] for call in announced.call_args_list] == [ids["evening"]]

    def test_a_split_night_keeps_the_score_at_an_end_it_still_has(
        self, db: Session, oura: Oura247Data, user: User
    ) -> None:
        store(db, oura, user, sent("a", 0, 200), sent("b", 230, 450))
        source_id = db.scalars(select(EventRecord.data_source_id)).one()
        HealthScoreFactory(data_source_id=source_id, user_id=user.id, provider=ProviderName.OURA, recorded_at=at(450))
        db.commit()
        # The part that ends there gets a new record, the longer one keeps the old record
        assert len(store(db, oura, user, sent("b", 0, 240), sent("c", 400, 450))) == 2
        assert db.scalars(select(HealthScore.recorded_at)).all() == [at(450)]
        store(db, oura, user, sent("b", 0, 240), sent("c", 400, 440))
        assert db.scalars(select(HealthScore)).all() == []

    def test_two_nights_can_swap_times(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 200), sent("b", 600, 900))
        rows = store(db, oura, user, sent("b", 0, 200), sent("a", 600, 900))
        assert rows == [("b", 0, 200, 200, 200, False), ("a", 600, 900, 300, 300, False)]

    @pytest.mark.parametrize("window", [(0, 380), (20, 390), (1000, 1300)])
    def test_a_second_stored_copy_under_the_same_id_goes(
        self, db: Session, oura: Oura247Data, user: User, window: tuple[int, int]
    ) -> None:
        store(db, oura, user, sent("a", 0, 400))
        store(db, oura, user, sent("copy", 2000, 2300))
        copy = db.scalars(select(EventRecord).where(EventRecord.external_id == "copy")).one()
        copy.external_id, copy.start_datetime, copy.end_datetime = "a", at(window[0]), at(window[1])
        db.commit()
        assert store(db, oura, user, sent("a", 0, 380)) == [("a", 0, 380, 380, 380, False)]


class TestVitals:
    """A night has one lowest heart rate and one breathing rate, whatever its number of sessions."""

    @staticmethod
    def stored(db: Session) -> dict[SeriesType, float]:
        types = {get_series_type_id(t): t for t in (SeriesType.resting_heart_rate, SeriesType.respiratory_rate)}
        return {
            types[row.series_type_definition_id]: float(row.avg or 0)
            for row in db.scalars(select(EventRecordAggregate))
        }

    @pytest.mark.parametrize("order", [(0, 1), (1, 0)])
    def test_the_lowest_rate_and_the_weighted_breath_of_all_sessions(
        self, db: Session, oura: Oura247Data, user: User, order: tuple[int, int]
    ) -> None:
        parts = [
            sent("main", 0, 300) | {"lowest_heart_rate": 48, "average_breath": 14.0},
            sent("tail", 310, 410) | {"lowest_heart_rate": 60, "average_breath": 18.0},
        ]
        store(db, oura, user, *(parts[i] for i in order))
        assert self.stored(db) == {SeriesType.resting_heart_rate: 48, SeriesType.respiratory_rate: 15}

    def test_time_two_sessions_share_counts_once_in_the_breath(
        self, db: Session, oura: Oura247Data, user: User
    ) -> None:
        main = sent("main", 0, 300) | {"average_breath": 14.0}
        store(db, oura, user, main, sent("inside", 100, 200) | {"average_breath": 18.0})
        assert self.stored(db) == {SeriesType.respiratory_rate: 14}
        store(db, oura, user, main, sent("half", 200, 400) | {"average_breath": 18.0})
        assert self.stored(db) == {SeriesType.respiratory_rate: 15}

    @pytest.mark.parametrize("ids", [("a", "b"), ("b", "a")])
    def test_equal_sessions_give_the_same_breath_every_time(
        self, db: Session, oura: Oura247Data, user: User, ids: tuple[str, str]
    ) -> None:
        breath = {"a": 14.0, "b": 18.0}
        for _ in range(8):
            store(db, oura, user, *(sent(i, 0, 300) | {"average_breath": breath[i]} for i in ids))
            assert self.stored(db) == {SeriesType.respiratory_rate: 14}

    def test_the_only_breath_counts_even_from_a_covered_session(
        self, db: Session, oura: Oura247Data, user: User
    ) -> None:
        store(db, oura, user, sent("main", 0, 300), sent("inside", 100, 200) | {"average_breath": 18.0})
        assert self.stored(db) == {SeriesType.respiratory_rate: 18}

    def test_a_session_without_values_does_not_count(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 300) | {"average_breath": 14.0}, sent("b", 310, 410))
        assert self.stored(db) == {SeriesType.respiratory_rate: 14}

    def test_the_values_of_a_removed_session_go(self, db: Session, oura: Oura247Data, user: User) -> None:
        tail = sent("tail", 310, 410) | {"lowest_heart_rate": 60, "average_breath": 18.0}
        store(db, oura, user, sent("main", 0, 300), tail)
        assert len(self.stored(db)) == 2
        store(db, oura, user, sent("main", 0, 300))
        assert self.stored(db) == {}


class TestOneWorkerAtATime:
    """What a worker fetched stays the newest until it is stored."""

    @pytest.fixture
    def held(self, oura: Oura247Data, user: User, mocker: MockerFixture) -> list[bool]:
        """Whether the user's sleep was locked at each request and save."""
        seen: list[bool] = []

        def locked() -> None:
            seen.append(bool(get_redis_client().exists(f"oura:sleep:{user.id}")))

        def answer(*args: Any, **_: Any) -> dict[str, Any]:
            locked()
            night = sent("night", 0, 400)
            return night if args[2].endswith("/night") else {"data": [night] if args[2].endswith("/sleep") else []}

        save = oura.save_sleep_data
        mocker.patch.object(oura, "_make_api_request", side_effect=answer)
        mocker.patch.object(oura, "save_sleep_data", side_effect=lambda *a, **k: (locked(), save(*a, **k))[1])
        return seen

    @staticmethod
    def webhook(db: Session, oura: Oura247Data, user: User) -> dict[str, Any]:
        UserConnectionFactory(user=user, provider="oura", provider_user_id="oura-user")
        db.commit()
        handler = OuraStrategy().webhooks
        assert handler is not None
        handler.data_247 = oura  # ty: ignore[missing-attribute]
        payload = {
            "event_type": "update",
            "data_type": "sleep",
            "object_id": "night",
            "event_time": EVENING.isoformat(),
            "user_id": "oura-user",
        }
        return handler.process_payload(db, payload, "trace")

    def test_a_webhook(self, db: Session, oura: Oura247Data, user: User, held: list[bool]) -> None:
        assert self.webhook(db, oura, user)["records_saved"] == 1
        assert held == [True, True, True]
        assert not get_redis_client().exists(f"oura:sleep:{user.id}")

    def test_a_sync(self, db: Session, oura: Oura247Data, user: User, held: list[bool]) -> None:
        assert oura._sync_sleep(db, str(user.id), EVENING, EVENING + timedelta(days=1)) == 1
        assert held == [True, True]

    def test_a_busy_lock_is_an_error_the_webhook_task_retries(
        self, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        mocker.patch("redis.lock.Lock.acquire", return_value=False)
        with pytest.raises(TimeoutError) as error, oura.sleep_lock(str(user.id)):
            pass
        assert not isinstance(error.value, ValueError)

    @pytest.mark.parametrize("lost_first", [False, True])
    def test_the_webhook_task_retries_longer_than_a_worker_can_hold_the_lock(
        self, oura: Oura247Data, user: User, mocker: MockerFixture, lost_first: bool
    ) -> None:
        now, saved = 0.0, []
        lock = mocker.patch("app.services.providers.oura.data_247.get_redis_client").return_value.lock

        def acquire() -> bool:
            nonlocal now
            # Taken just before, and renewed at the last moment
            free = 2 * lock.call_args.kwargs["timeout"]
            if lost_first and now == 0:
                return True
            wait = min(lock.call_args.kwargs["blocking_timeout"], max(free - now, 0))
            now += wait
            return now >= free

        def process(*_: Any) -> dict[str, Any]:
            with oura.sleep_lock(str(user.id)) as renew:
                renew()
                saved.append(now)
            return {}

        def retry(*_: Any, exc: Exception, countdown: int | None = None) -> Retry:
            nonlocal now
            now += process_webhook_push.default_retry_delay if countdown is None else countdown
            return Retry(exc=exc)

        lock.return_value.acquire.side_effect = acquire
        lock.return_value.reacquire.side_effect = [LockNotOwnedError(), None] if lost_first else [None]
        factory = mocker.patch("app.integrations.celery.tasks.webhook_push_task.ProviderFactory").return_value
        factory.get_provider.return_value.webhooks.process_payload.side_effect = process
        mocker.patch("app.integrations.celery.tasks.webhook_push_task.SessionLocal")
        mocker.patch.object(process_webhook_push, "retry", side_effect=retry)
        for _ in range(1 + process_webhook_push.max_retries):
            with suppress(Retry):
                process_webhook_push.run("oura", {}, "trace")
                break
        assert len(saved) == 1

    @pytest.mark.parametrize("worker", ["webhook", "sync"])
    @pytest.mark.parametrize("taken", [False, True])
    def test_a_fetch_that_outlasts_the_lock_is_not_stored(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture, worker: str, taken: bool
    ) -> None:
        key = f"oura:sleep:{user.id}"
        store(db, oura, user, sent("night", 0, 360))

        def slow(*args: Any, **_: Any) -> dict[str, Any]:
            get_redis_client().delete(key)
            if taken:
                get_redis_client().set(key, "another worker", ex=60)
            old = sent("night", 0, 300)
            return old if args[2].endswith("/night") else {"data": [old]}

        mocker.patch.object(oura, "_make_api_request", side_effect=slow)
        run = {
            "webhook": lambda: self.webhook(db, oura, user),
            "sync": lambda: oura._sync_sleep(db, str(user.id), EVENING, EVENING + timedelta(days=1)),
        }[worker]
        with pytest.raises(TimeoutError):
            run()
        assert nights(db) == [("night", 0, 360, 360, 360, False)]
        assert bool(get_redis_client().exists(key)) == taken

    def test_the_save_starts_with_the_full_time_on_the_lock(self, oura: Oura247Data, user: User) -> None:
        key = f"oura:sleep:{user.id}"
        with oura.sleep_lock(str(user.id)) as renew:
            get_redis_client().expire(key, 5)
            renew()
            assert get_redis_client().ttl(key) > 250

    def test_a_lock_that_expired_does_not_fail_the_save(self, oura: Oura247Data, user: User) -> None:
        with oura.sleep_lock(str(user.id)):
            get_redis_client().delete(f"oura:sleep:{user.id}")


class TestOneNight:
    def test_sleeps_further_apart_than_the_gap_stay_apart(self, db: Session, oura: Oura247Data, user: User) -> None:
        assert store(db, oura, user, sent("a", 0, 200), sent("b", 320, 400)) == [("a", 0, 400, 280, 280, False)]
        rows = store(db, oura, user, sent("a", 0, 200), sent("b", 325, 400))
        assert rows == [("a", 0, 200, 200, 200, False), ("b", 325, 400, 75, 75, False)]

    def test_time_two_sessions_share_counts_once(self, db: Session, oura: Oura247Data, user: User) -> None:
        assert store(db, oura, user, sent("a", 0, 300), sent("b", 240, 480)) == [("a", 0, 480, 480, 480, False)]
        assert stage_minutes(db) == 480

    @pytest.mark.parametrize("order", [(0, 1, 2), (2, 1, 0), (1, 2, 0)])
    def test_latency_is_the_longest_sessions(
        self, db: Session, oura: Oura247Data, user: User, order: tuple[int, ...]
    ) -> None:
        parts = [sent("a", 0, 150, latency=1), sent("b", 160, 300, latency=2), sent("c", 310, 550, latency=3)]
        store(db, oura, user, *(parts[i] for i in order))
        assert db.scalars(select(SleepDetails.sleep_latency_seconds)).all() == [3]

    def test_a_main_sleep_names_the_night_before_a_longer_nap(self, db: Session, oura: Oura247Data, user: User) -> None:
        rows = store(db, oura, user, sent("nap", 0, 150, kind="sleep"), sent("main", 160, 260))
        assert rows == [("main", 0, 260, 250, 250, False)]

    def test_efficiency_is_weighted_by_time_in_bed(self, db: Session, oura: Oura247Data, user: User) -> None:
        store(db, oura, user, sent("a", 0, 100) | {"efficiency": 60}, sent("b", 110, 410) | {"efficiency": 90})
        assert db.scalars(select(SleepDetails.sleep_efficiency_score)).all() == [82.5]

    def test_an_unreadable_time_leaves_only_that_session_out(self, db: Session, oura: Oura247Data, user: User) -> None:
        broken = sent("x", 0, 100) | {"bedtime_end": "nonsense"}
        assert store(db, oura, user, broken, sent("a", 0, 400)) == [("a", 0, 400, 400, 400, False)]


@pytest.mark.parametrize("fetched", [False, True])
def test_a_time_without_an_offset_does_not_stop_the_others(
    db: Session, oura: Oura247Data, user: User, mocker: MockerFixture, fetched: bool
) -> None:
    odd = sent("odd", 1440, 1800)
    odd |= {key: odd[key].removesuffix("+00:00") for key in ("bedtime_start", "bedtime_end")}
    docs = [sent("a", 0, 400), odd]
    if fetched:
        mocker.patch.object(oura, "_make_api_request", return_value={"data": docs})
        docs = oura.get_sleep_data(db, str(user.id), EVENING, EVENING + timedelta(days=2))
    assert [row[:3] for row in store(db, oura, user, *docs)] == [("a", 0, 400), ("odd", 1440, 1800)]


class TestFetch:
    """A night is fetched whole: its first part can be on the day before."""

    @pytest.fixture
    def listed(self, oura: Oura247Data, mocker: MockerFixture) -> list[dict[str, Any]]:
        docs = [
            sent("yesterday", -900, -600),
            sent("evening", 0, 60, kind="sleep"),
            sent("night", 150, 500),
            sent("false alarm", 510, 590, kind="rest"),
            sent("next", 700, 900),
        ]

        def answer(*args: Any, params: dict[str, Any] | None = None, **_: Any) -> dict[str, Any]:
            endpoint = args[2]
            for doc in docs:
                if endpoint.endswith(f"/{doc['id']}"):
                    return doc
            assert params is not None
            return {"data": [d for d in docs if params["start_date"] <= d["day"] <= params["end_date"][:10]]}

        mocker.patch.object(oura, "_make_api_request", side_effect=answer)
        return docs

    @pytest.mark.parametrize(
        ("day", "expected"),
        [
            (1, []),
            (2, ["yesterday", "evening", "night"]),
            (3, ["evening", "night", "next"]),
            (4, []),
        ],
    )
    def test_a_day_brings_its_whole_nights_and_no_others(
        self,
        db: Session,
        oura: Oura247Data,
        user: User,
        listed: list[dict[str, Any]],
        day: int,
        expected: list[str],
    ) -> None:
        asked = datetime(2026, 3, day, tzinfo=timezone.utc)
        assert [d["id"] for d in oura.get_sleep_data(db, str(user.id), asked, asked)] == expected

    def test_a_night_that_splits_keeps_the_part_on_the_day_before(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]]
    ) -> None:
        listed[:] = [sent("evening", -120, 90), sent("night", 180, 540)]
        assert store(db, oura, user, *listed) == [("night", -120, 540, 570, 570, False)]
        listed[1] = sent("night", 240, 540)
        notify(db, oura, user, "night")
        assert nights(db) == [("evening", -120, 90, 210, 210, False), ("night", 240, 540, 300, 300, False)]

    def test_a_later_day_leaves_a_stored_night_that_split_alone(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]]
    ) -> None:
        listed[:] = [sent("evening", -120, 90), sent("night", 180, 540), sent("next", 1440, 1900)]
        before = store(db, oura, user, *listed)
        listed[1] = sent("night", 240, 540)
        notify(db, oura, user, "next")
        assert nights(db) == before
        notify(db, oura, user, "night")
        assert [row[:3] for row in nights(db)] == [("evening", -120, 90), ("night", 240, 540), ("next", 1440, 1900)]

    def test_a_deleted_part_of_a_night_goes_when_its_own_day_is_fetched(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]]
    ) -> None:
        listed[:] = [sent("evening", -120, 90), sent("night", 180, 540)]
        store(db, oura, user, *listed)
        listed[1]["type"] = "deleted"
        notify(db, oura, user, "night")
        assert nights(db) == [("evening", -120, 90, 210, 210, False)]

    def test_a_session_moved_away_keeps_the_rest_of_its_stored_night(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]]
    ) -> None:
        listed[:] = [sent("evening", -120, 90), sent("night", 180, 540)]
        store(db, oura, user, *listed)
        listed[1] = sent("night", 600, 900)
        notify(db, oura, user, "night")
        assert [row[:3] for row in nights(db)] == [("evening", -120, 90), ("night", 600, 900)]

    @pytest.mark.parametrize("day", ["", "unreadable"])
    def test_a_webhook_session_without_a_day_keeps_the_rest_of_its_night(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]], day: str
    ) -> None:
        listed[:] = [sent("evening", -120, 90), sent("night", 180, 540)]
        before = store(db, oura, user, *listed)
        listed[1]["day"] = day
        notify(db, oura, user, "night")
        assert nights(db) == before

    def test_a_replacement_the_list_lacks_keeps_the_other_night_of_the_stored_sleep(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        evening, night = sent("evening", -120, 90), sent("night", 180, 540)
        store(db, oura, user, evening, night)
        mocker.patch.object(oura, "_make_api_request", side_effect=[sent("new", 240, 540), {"data": [evening]}])
        notify(db, oura, user, "new")
        assert [row[:3] for row in nights(db)] == [("evening", -120, 90), ("new", 240, 540)]

    def test_the_fetched_session_wins_over_an_older_copy_in_the_list(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        old, new = sent("night", 0, 400), sent("night", 0, 380)
        mocker.patch.object(oura, "_make_api_request", side_effect=[new, {"data": [old]}])
        notify(db, oura, user, "night")
        assert nights(db) == [("night", 0, 380, 380, 380, False)]

    def test_a_webhook_for_one_session_keeps_the_rest_of_its_night(
        self, db: Session, oura: Oura247Data, user: User, listed: list[dict[str, Any]]
    ) -> None:
        before = store(db, oura, user, *listed[1:3])
        notify(db, oura, user, "night")
        assert before == [("night", 0, 500, 410, 410, False)]
        assert before[0] in nights(db)

    def test_a_webhook_session_missing_from_the_list_is_stored(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        mocker.patch.object(oura, "_make_api_request", side_effect=[sent("night", 150, 500), {"data": []}])
        notify(db, oura, user, "night")
        assert nights(db) == [("night", 150, 500, 350, 350, False)]

    def test_a_list_that_breaks_off_is_an_error(
        self, db: Session, oura: Oura247Data, user: User, mocker: MockerFixture
    ) -> None:
        page = {"data": [sent("a", 0, 60)], "next_token": "more"}
        mocker.patch.object(oura, "_make_api_request", side_effect=[page, RuntimeError("no second page")])
        with pytest.raises(RuntimeError):
            oura.get_sleep_data(db, str(user.id), EVENING, EVENING)


def test_a_new_night_is_announced_once(db: Session, oura: Oura247Data, user: User, mocker: MockerFixture) -> None:
    announced = mocker.patch("app.services.event_record_service.on_sleep_created")
    store(db, oura, user, sent("a", 0, 400))
    store(db, oura, user, sent("a", 0, 400))
    assert announced.call_count == 1
    store(db, oura, user, sent("b", 0, 380))
    store(db, oura, user, sent("b", 0, 380))
    assert announced.call_count == 2
