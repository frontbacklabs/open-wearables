"""A Garmin night re-sent under a new id takes the place of its stored copies. All times and values are invented."""

from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any
from unittest.mock import MagicMock, create_autospec
from uuid import uuid4

import pytest
from pytest_mock import MockerFixture
from sqlalchemy import Engine, delete, text
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, HealthScore, ProviderPriority, SleepDetails, User
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.repositories.user_repository import UserRepository
from app.schemas.enums import ProviderName
from app.schemas.sync_status import DataTypeKind
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.oauth import GarminOAuth
from app.services.summaries_service import SummariesService
from tests.factories import DataSourceFactory, EventRecordFactory, SleepDetailsFactory, UserFactory

T0 = datetime(2025, 3, 10, 22, tzinfo=timezone.utc)
FINAL, TENTATIVE, ENHANCED = "AUTO_FINAL", "AUTO_TENTATIVE", "ENHANCED_TENTATIVE"


def at(hours: float) -> datetime:
    return T0 + timedelta(hours=hours)


def night(
    summary_id: str | None,
    start: float = 0,
    hours: float = 8,
    *,
    validation: str | None = FINAL,
    score: int | None = None,
    phases: bool = True,
    timeline: bool = False,
    naps: list[tuple[float, float]] | None = None,
) -> dict[str, Any]:
    """A Garmin sleep; with phases an eighth of it is deep, an eighth REM and the rest light."""
    seconds = int(hours * 3600)
    begin = int(at(start).timestamp())
    item: dict[str, Any] = {
        "startTimeInSeconds": begin,
        "startTimeOffsetInSeconds": 0,
        "durationInSeconds": seconds,
        "validation": validation,
    }
    if summary_id:
        item["summaryId"] = summary_id
    if phases:
        item |= {
            "deepSleepDurationInSeconds": seconds // 8,
            "remSleepInSeconds": seconds // 8,
            "lightSleepDurationInSeconds": seconds - 2 * (seconds // 8),
            "awakeDurationInSeconds": 0,
        }
    if timeline:
        item["sleepLevelsMap"] = {"light": [{"startTimeInSeconds": begin, "endTimeInSeconds": begin + seconds}]}
    if score is not None:
        item["overallSleepScore"] = {"value": score}
    if naps:
        item["naps"] = [
            {
                "napStartTimeInSeconds": int(at(nap_start).timestamp()),
                "napDurationInSeconds": int(nap_hours * 3600),
                "napOffsetInSeconds": 0,
            }
            for nap_start, nap_hours in naps
        ]
    return item


@pytest.fixture
def garmin() -> Garmin247Data:
    oauth = GarminOAuth(
        user_repo=create_autospec(UserRepository, instance=True),
        connection_repo=UserConnectionRepository(),
        provider_name="garmin",
        api_base_url="https://apis.garmin.com",
    )
    return Garmin247Data(provider_name="garmin", api_base_url="https://apis.garmin.com", oauth=oauth)


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


def rows(db: Session, user_id: str) -> list[tuple[EventRecord, SleepDetails]]:
    db.expire_all()
    return [
        (record, details)
        for record, details in db.query(EventRecord, SleepDetails)
        .join(DataSource, DataSource.id == EventRecord.data_source_id)
        .join(SleepDetails, SleepDetails.record_id == EventRecord.id)
        .filter(DataSource.user_id == user_id)
        .order_by(EventRecord.start_datetime, EventRecord.end_datetime)
    ]


def windows(db: Session, user_id: str) -> list[tuple[str | None, datetime, datetime]]:
    return [(record.external_id, record.start_datetime, record.end_datetime) for record, _ in rows(db, user_id)]


def scores(db: Session, user_id: str) -> list[tuple[int, datetime]]:
    query = db.query(HealthScore).filter(HealthScore.user_id == user_id).order_by(HealthScore.recorded_at)
    return [(int(score.value or 0), score.recorded_at) for score in query]


def stored_garmin_night(user: User, external_id: str | None, start: float, end: float, **details: Any) -> EventRecord:
    """A copy stored before overlaps were resolved, e.g. on a source of its own."""
    source = details.pop("source", None) or DataSourceFactory(
        user=user, provider=ProviderName.GARMIN, source="garmin", device_model=None, device_type=None
    )
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep_session",
        source_name="Garmin",
        external_id=external_id,
        start_datetime=at(start),
        end_datetime=at(end),
        duration_seconds=int((end - start) * 3600),
        zone_offset="+00:00",
    )
    SleepDetailsFactory(event_record=record, **{"provider_state": TENTATIVE, "is_nap": False, **details})
    return record


class TestResentNight:
    def test_a_new_id_and_a_later_end_replace_the_stored_night(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=6, validation=TENTATIVE, score=60)])
        ((before, _),) = rows(db, user.id)
        record_id = before.id

        count = garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=8, score=80)])

        ((record, details),) = rows(db, user.id)
        assert (record.id, record.external_id) == (record_id, "b")
        assert (record.start_datetime, record.end_datetime, record.duration_seconds) == (at(0), at(8), 28800)
        assert (details.sleep_total_duration_minutes, details.sleep_deep_minutes) == (480, 60)
        assert details.provider_state == FINAL
        assert scores(db, user.id) == [(80, at(8))]
        assert count == 1  # the score: a replaced night is not a new record

    def test_a_shorter_correction_of_equal_rank_stands(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, score=80)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("b", start=1, hours=5, score=70)])

        assert windows(db, user.id) == [("b", at(1), at(6))]
        assert scores(db, user.id) == [(70, at(6))]
        # Coverage and the days it left follow the night
        coverage = data_type_coverage_repository.get(db, user.id, "garmin", "sleep", DataTypeKind.EVENT)
        assert coverage is not None
        assert (coverage.coverage_start, coverage.coverage_end) == (at(1), at(6))

    @pytest.mark.parametrize("tentative", [TENTATIVE, ENHANCED])
    def test_tentative_after_final_is_left_out(
        self, db: Session, garmin: Garmin247Data, user: User, tentative: str
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=7, score=80)])

        count = garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=9, validation=tentative, score=95)])

        assert count == 0
        assert windows(db, user.id) == [("a", at(0), at(7))]
        assert scores(db, user.id) == [(80, at(7))]

    @pytest.mark.parametrize("better", [ENHANCED, FINAL, "MANUAL", "DEVICE", None])
    def test_a_more_settled_delivery_replaces_a_tentative_one(
        self, db: Session, garmin: Garmin247Data, user: User, better: str | None
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, validation=TENTATIVE, score=60)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=7, validation=better, score=80)])

        assert windows(db, user.id) == [("b", at(0), at(7))]
        assert scores(db, user.id) == [(80, at(7))]

    @pytest.mark.parametrize("final_first", [True, False])
    def test_two_revisions_in_one_batch(
        self, db: Session, garmin: Garmin247Data, user: User, final_first: bool
    ) -> None:
        batch = [night("final", hours=7, score=80), night("draft", hours=9, validation=TENTATIVE, score=60)]

        garmin.process_items_batch(db, user.id, "sleeps", batch if final_first else batch[::-1])

        ((record, details),) = rows(db, user.id)
        assert (record.external_id, record.end_datetime) == ("final", at(7))
        assert details.sleep_total_duration_minutes == 420
        assert scores(db, user.id) == [(80, at(7))]

    def test_the_last_of_equal_revisions_in_one_batch_stands(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=9, score=60), night("b", hours=7)])

        assert windows(db, user.id) == [("b", at(0), at(7))]
        assert scores(db, user.id) == []

    def test_one_id_final_then_tentative_in_one_batch_keeps_the_final_score(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        batch = [night("a", hours=7, score=80), night("a", hours=7, validation=TENTATIVE, score=60)]

        garmin.process_items_batch(db, user.id, "sleeps", batch)

        assert scores(db, user.id) == [(80, at(7))]

    @pytest.mark.parametrize("measured_last", [True, False])
    def test_the_replaced_night_holds_nothing_of_the_old_details(
        self, db: Session, garmin: Garmin247Data, user: User, measured_last: bool
    ) -> None:
        measured = night("measured", hours=8, timeline=True)
        bare = night("bare", hours=7, phases=False)
        first, last = (bare, measured) if measured_last else (measured, bare)

        garmin.process_items_batch(db, user.id, "sleeps", [first])
        garmin.process_items_batch(db, user.id, "sleeps", [last])

        ((record, details),) = rows(db, user.id)
        values = (details.sleep_total_duration_minutes, details.sleep_deep_minutes, details.sleep_efficiency_score)
        if measured_last:
            assert record.external_id == "measured"
            assert values == (480, 60, 100)
            assert details.sleep_stages is not None
            assert len(details.sleep_stages) == 1
        else:
            assert record.external_id == "bare"
            assert values == (None, None, None)
            assert details.sleep_stages is None
            assert details.sleep_time_in_bed_minutes == 420

    def test_no_created_event_for_a_replacement(
        self, mocker: MockerFixture, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        mocker.patch("app.services.event_record_service.svix_service.is_enabled", autospec=True, return_value=True)
        announce: MagicMock = mocker.patch("app.services.event_record_service.on_sleep_created", autospec=True)
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=6, validation=TENTATIVE)])
        db.commit()
        assert announce.call_count == 1

        garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=8)])
        db.commit()
        garmin.save_sleep_data(db, user.id, garmin.normalize_sleep(night("c", hours=7), user.id)[0])

        assert windows(db, user.id) == [("c", at(0), at(7))]
        assert announce.call_count == 1


class TestStoredCopies:
    @pytest.mark.parametrize("own_id_stored", [True, False])
    def test_several_stored_copies_become_one(
        self, mocker: MockerFixture, db: Session, garmin: Garmin247Data, user: User, own_id_stored: bool
    ) -> None:
        dirty = mocker.patch("app.repositories.event_record_repository.mark_dirty_days", autospec=True)
        small = stored_garmin_night(user, "c" if own_id_stored else "a", 0, 1.5)
        large = stored_garmin_night(user, "b", 0.5, 7, source=db.get(DataSource, small.data_source_id))
        for end, value in ((1.5, 50), (7, 60)):
            db.add(
                HealthScore(
                    id=uuid4(), user_id=user.id, provider="garmin", category="sleep", value=value, recorded_at=at(end)
                )
            )
        db.commit()
        kept_id = small.id if own_id_stored else large.id
        source_id = small.data_source_id

        garmin.process_items_batch(db, user.id, "sleeps", [night("c", hours=8, score=80)])

        ((record, _),) = rows(db, user.id)
        assert record.id == kept_id
        assert windows(db, user.id) == [("c", at(0), at(8))]
        assert scores(db, user.id) == [(80, at(8))]
        marked = {day for call in dirty.call_args_list for day in call.args[1]}
        assert marked == {(source_id, at(0).date()), (source_id, at(8).date())}

    def test_copies_on_other_data_sources_are_the_same_night(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        other = DataSourceFactory(user=user, provider=ProviderName.GARMIN, source="garmin", device_model="Invented 1")
        stored_garmin_night(user, "a", 0, 6, source=other)
        stored_garmin_night(user, "b", 0, 7)
        db.commit()

        garmin.process_items_batch(db, user.id, "sleeps", [night("c", hours=8)])

        assert windows(db, user.id) == [("c", at(0), at(8))]

    @pytest.mark.parametrize("stored_id", ["a", None])
    @pytest.mark.parametrize("path", ["batch", "single"])
    def test_a_delivery_without_an_id_keeps_the_stored_ones(
        self, db: Session, garmin: Garmin247Data, user: User, stored_id: str | None, path: str
    ) -> None:
        record_id = stored_garmin_night(user, stored_id, 0, 6).id
        db.commit()
        item = night(None, hours=8)

        if path == "batch":
            garmin.process_items_batch(db, user.id, "sleeps", [item])
        else:
            garmin.save_sleep_data(db, user.id, garmin.normalize_sleep(item, user.id)[0])

        ((record, details),) = rows(db, user.id)
        assert (record.id, record.external_id, record.end_datetime) == (record_id, stored_id, at(8))
        assert (details.sleep_total_duration_minutes, details.provider_state) == (480, FINAL)

    def test_a_missing_nap_flag_is_a_main_sleep(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        stored_garmin_night(user, "a", 0, 6, is_nap=None)
        db.commit()

        garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=8)])

        assert windows(db, user.id) == [("b", at(0), at(8))]

    def test_saving_one_sleep_replaces_or_leaves_out_too(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        for item in (
            night("a", hours=6, validation=TENTATIVE),
            night("b", hours=8),
            night("c", hours=9, validation=TENTATIVE),
        ):
            garmin.save_sleep_data(db, user.id, garmin.normalize_sleep(item, user.id)[0])

        ((record, details),) = rows(db, user.id)
        assert (record.external_id, record.end_datetime, details.sleep_total_duration_minutes) == ("b", at(8), 480)


class TestSeparateSleep:
    def test_two_sleeps_on_one_wake_date_are_both_kept(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        """The second starts exactly when the first ends, the third later the same day."""
        for item in (night("a", 2.5, 3), night("b", 5.5, 2), night("c", 10, 1.5)):
            garmin.process_items_batch(db, user.id, "sleeps", [item])

        assert [external_id for external_id, _, _ in windows(db, user.id)] == ["a", "b", "c"]
        (summary,) = SummariesService().get_sleep_summaries(db, user.id, at(0), at(48), None, 10).data
        assert summary.duration_minutes == 390

    def test_a_night_and_its_nap_and_the_nap_changed(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, validation=TENTATIVE, naps=[(16, 1)])])
        assert [details.is_nap for _, details in rows(db, user.id)] == [False, True]

        garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=8.5, naps=[(16.25, 0.5)])])

        assert windows(db, user.id) == [
            ("b", at(0), at(8.5)),
            (f"b-nap-{int(at(16.25).timestamp())}", at(16.25), at(16.75)),
        ]

    def test_a_nap_is_not_compared_with_a_main_sleep(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("b", start=30, hours=8, naps=[(7, 0.5)])])

        assert [(external_id or "")[:5] for external_id, _, _ in windows(db, user.id)] == ["a", "b-nap", "b"]

    def test_other_users_and_providers_are_untouched(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        neighbour = UserFactory()
        garmin.process_items_batch(db, neighbour.id, "sleeps", [night("theirs", hours=7)])
        stored_garmin_night(
            user, "ring", 0, 7, source=DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")
        )
        db.commit()

        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=6, validation=TENTATIVE)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("b", hours=8)])

        assert windows(db, neighbour.id) == [("theirs", at(0), at(7))]
        assert windows(db, user.id) == [("ring", at(0), at(7)), ("b", at(0), at(8))]

    @pytest.mark.parametrize("start", ["missing", 0, None])
    @pytest.mark.parametrize("summary_id", ["a", "new", None])
    def test_an_item_without_a_start_changes_nothing(
        self, db: Session, garmin: Garmin247Data, user: User, start: str | int | None, summary_id: str | None
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, score=80)])
        item = night(summary_id, hours=8, score=10)
        if start == "missing":
            del item["startTimeInSeconds"]
        else:
            item["startTimeInSeconds"] = start

        garmin.process_items_batch(db, user.id, "sleeps", [item])

        assert windows(db, user.id) == [("a", at(0), at(8))]
        assert scores(db, user.id) == [(80, at(8))]


def add_score(db: Session, user: User, value: int, end: float) -> None:
    db.add(
        HealthScore(id=uuid4(), user_id=user.id, provider="garmin", category="sleep", value=value, recorded_at=at(end))
    )


def store(db: Session, garmin: Garmin247Data, user: User, path: str, item: dict[str, Any]) -> None:
    """Hand one item to the webhook batch or to the save of a single sleep."""
    if path == "batch":
        garmin.process_items_batch(db, user.id, "sleeps", [item])
    else:
        garmin.save_sleep_data(db, user.id, garmin.normalize_sleep(item, user.id)[0])


def snapshot(db: Session, user_id: str) -> list[tuple[Any, ...]]:
    """Everything stored of the user's sleeps and their scores, to tell whether anything changed."""
    sleeps = [
        tuple(getattr(row, column.key) for row in pair for column in type(row).__table__.columns)
        for pair in rows(db, user_id)
    ]
    return [*sleeps, *scores(db, user_id)]


class TestOneStep:
    """Blocked deliveries drop out first; then each winner takes its place completely or not at all."""

    @pytest.mark.parametrize("reverse", [False, True])
    def test_a_delivery_blocked_by_a_stored_night_does_not_win_the_batch(
        self, db: Session, garmin: Garmin247Data, user: User, reverse: bool
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8)])
        batch = [night("b", 7, 3, validation=ENHANCED), night("c", 8.5, 1.5, validation=TENTATIVE)]

        garmin.process_items_batch(db, user.id, "sleeps", batch[::-1] if reverse else batch)

        assert windows(db, user.id) == [("a", at(0), at(8)), ("c", at(8.5), at(10))]

    @pytest.mark.parametrize("resent_with", ["same night", "another night"])
    @pytest.mark.parametrize("extra_copy", [False, True])
    def test_a_nap_never_removes_the_score_of_a_night(
        self, db: Session, garmin: Garmin247Data, user: User, resent_with: str, extra_copy: bool
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, score=80, naps=[(7, 1)])])
        if extra_copy:
            source = db.query(DataSource).filter(DataSource.user_id == user.id).one()
            stored_garmin_night(user, "older-nap", 7.25, 8, source=source, is_nap=True)
            db.commit()
        naps = [(7.0, 0.8)]
        item = night("a", hours=8, naps=naps) if resent_with == "same night" else night("b", 30, 8, naps=naps)

        garmin.process_items_batch(db, user.id, "sleeps", [item])

        stored_naps = [record.end_datetime for record, details in rows(db, user.id) if details.is_nap]
        assert stored_naps == [at(7.8)]
        assert scores(db, user.id) == [(80, at(8))]

    @pytest.mark.parametrize("path", ["batch", "single"])
    @pytest.mark.parametrize("summary_id", ["c", None])
    def test_a_night_that_cannot_move_changes_nothing(
        self, db: Session, garmin: Garmin247Data, user: User, path: str, summary_id: str | None
    ) -> None:
        """A nap of the same source holds exactly the window the stored nights would move to."""
        first = stored_garmin_night(user, "a", 0, 7)
        source = db.get(DataSource, first.data_source_id)
        stored_garmin_night(user, "b", 0, 7.5, source=source, sleep_deep_minutes=33)
        stored_garmin_night(user, "nap", 1, 8, source=source, is_nap=True)
        add_score(db, user, 70, 7)
        add_score(db, user, 75, 7.5)
        db.commit()
        before = snapshot(db, user.id)

        store(db, garmin, user, path, night(summary_id, 1, 7, score=90))

        assert snapshot(db, user.id) == before

    @pytest.mark.parametrize("path", ["batch", "single"])
    def test_an_accepted_sleep_stores_its_own_state(
        self, db: Session, garmin: Garmin247Data, user: User, path: str
    ) -> None:
        """Without a validation it is settled, so the tentative delivery after it is left out."""
        store(db, garmin, user, path, night("a", hours=8, validation=TENTATIVE, naps=[(16, 1)]))
        store(db, garmin, user, path, night("a", hours=8, validation=None, naps=[(16, 1)]))
        assert {details.provider_state for _, details in rows(db, user.id)} == {None}

        store(db, garmin, user, path, night("b", 1, 8, validation=ENHANCED))

        assert ("a", at(0), at(8)) in windows(db, user.id)
        assert "b" not in [external_id for external_id, _, _ in windows(db, user.id)]

    def test_a_resent_id_keeps_the_other_values_it_leaves_out(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, validation=TENTATIVE, score=80)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, validation=None, phases=False)])

        ((_, details),) = rows(db, user.id)
        assert (details.sleep_total_duration_minutes, details.sleep_deep_minutes) == (480, 60)
        assert details.provider_state is None
        assert scores(db, user.id) == [(80, at(8))]

    def test_a_resent_night_keeps_its_score_when_a_copy_with_its_end_goes(
        self, db: Session, garmin: Garmin247Data, user: User
    ) -> None:
        source = db.get(DataSource, stored_garmin_night(user, "a", 0, 8).data_source_id)
        stored_garmin_night(user, "older", 0.5, 8, source=source)
        add_score(db, user, 80, 8)
        db.commit()

        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8)])

        assert windows(db, user.id) == [("a", at(0), at(8))]
        assert scores(db, user.id) == [(80, at(8))]

    @pytest.mark.parametrize("new_score", [None, 85])
    def test_a_replaced_night_takes_its_score_with_it(
        self, db: Session, garmin: Garmin247Data, user: User, new_score: int | None
    ) -> None:
        """The new night ends when the old one did, so the old score would pass for its own."""
        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8, score=80)])
        garmin.process_items_batch(db, user.id, "sleeps", [night("b", 1, 7, score=new_score)])

        assert windows(db, user.id) == [("b", at(1), at(8))]
        assert scores(db, user.id) == ([] if new_score is None else [(new_score, at(8))])

    @pytest.mark.parametrize("blocked_first", [True, False])
    def test_a_night_that_cannot_move_does_not_stop_the_others(
        self, db: Session, garmin: Garmin247Data, user: User, blocked_first: bool
    ) -> None:
        source = db.get(DataSource, stored_garmin_night(user, "a", 0, 7).data_source_id)
        stored_garmin_night(user, "nap", 1, 8, source=source, is_nap=True)
        stored_garmin_night(user, "x", 24, 30, source=source)
        db.commit()
        batch = [night("c", 1, 7, score=60), night("y", 24, 8, score=90)]

        garmin.process_items_batch(db, user.id, "sleeps", batch if blocked_first else batch[::-1])

        assert windows(db, user.id) == [("a", at(0), at(7)), ("nap", at(1), at(8)), ("y", at(24), at(32))]
        assert scores(db, user.id) == [(90, at(32))]

    def test_the_window_of_a_copy_that_goes_is_free(self, db: Session, garmin: Garmin247Data, user: User) -> None:
        kept_id = (kept := stored_garmin_night(user, "a", 0, 7)).id
        stored_garmin_night(user, "b", 0, 8, source=db.get(DataSource, kept.data_source_id))
        db.commit()

        garmin.process_items_batch(db, user.id, "sleeps", [night("a", hours=8)])

        ((record, _),) = rows(db, user.id)
        assert (record.id, record.external_id, record.end_datetime) == (kept_id, "a", at(8))

    @pytest.mark.parametrize("summary_id", ["a", None])
    @pytest.mark.parametrize("path", ["batch", "single"])
    def test_the_same_item_again_changes_nothing(
        self, mocker: MockerFixture, db: Session, garmin: Garmin247Data, user: User, path: str, summary_id: str | None
    ) -> None:
        item = night(summary_id, hours=8, score=80, timeline=True, naps=[(16, 1)])
        garmin.process_items_batch(db, user.id, "sleeps", [item])
        db.commit()
        before = snapshot(db, user.id)
        dirty = mocker.patch("app.repositories.event_record_repository.mark_dirty_days", autospec=True)

        store(db, garmin, user, path, item)

        assert snapshot(db, user.id) == before
        assert not [day for call in dirty.call_args_list for day in call.args[1]]


@pytest.fixture
def committed_users(engine: Engine) -> Generator[list[str], None, None]:
    """Two users committed for real, for sessions that must see each other; removed with all they own."""
    user_ids = [f"overlap-{uuid4()}" for _ in range(2)]
    with Session(engine) as session:
        # Creating a source also commits a global priority outside the user's cascade
        had_priority = session.query(ProviderPriority).filter_by(provider=ProviderName.GARMIN).first() is not None
        session.add_all(User(id=user_id) for user_id in user_ids)
        session.commit()
    yield user_ids
    with Session(engine) as session:
        session.execute(delete(User).where(User.id.in_(user_ids)))
        if not had_priority:
            session.execute(delete(ProviderPriority).where(ProviderPriority.provider == ProviderName.GARMIN))
        session.commit()


def test_two_workers_storing_two_revisions_leave_one_night(
    engine: Engine, garmin: Garmin247Data, committed_users: list[str]
) -> None:
    """The first transaction stays open until PostgreSQL reports the second one waiting for it."""
    committed_user = committed_users[0]

    def second_worker(connection: Any) -> None:
        with Session(connection) as session:
            session.execute(text("SET LOCAL lock_timeout = '5s'"))
            garmin.process_items_batch(session, committed_user, "sleeps", [night("b", hours=8)])
            session.commit()

    with Session(engine) as setup:
        # The data source exists already, so neither worker waits for the other to create it
        garmin.process_items_batch(setup, committed_user, "sleeps", [night("earlier", start=-48)])
        setup.commit()

    with (
        engine.connect() as first_connection,
        engine.connect() as second_connection,
        engine.connect() as observer,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        first_pid = first_connection.scalar(text("SELECT pg_backend_pid()"))
        second_pid = second_connection.scalar(text("SELECT pg_backend_pid()"))
        first_connection.commit()
        second_connection.commit()
        with Session(first_connection) as first:
            garmin.process_items_batch(first, committed_user, "sleeps", [night("a", hours=6)])
            waiting = pool.submit(second_worker, second_connection)
            deadline = monotonic() + 4
            blocked = text("SELECT :first = ANY(pg_blocking_pids(:second))")
            while not observer.scalar(blocked, {"first": first_pid, "second": second_pid}):
                assert not waiting.done(), "the second worker never waited for the first"
                assert monotonic() < deadline, "the second worker never waited for the first"
            first.commit()
        waiting.result(timeout=5)

    with Session(engine) as session:
        assert windows(session, committed_user) == [("earlier", at(-48), at(-40)), ("b", at(0), at(8))]


def test_two_users_do_not_wait_for_each_other(
    engine: Engine, garmin: Garmin247Data, committed_users: list[str]
) -> None:
    """The second user's night is replaced and committed while the first user's transaction is still open."""
    with Session(engine) as setup:
        for user_id in committed_users:
            garmin.process_items_batch(setup, user_id, "sleeps", [night("a", hours=6)])
        setup.commit()

    with Session(engine) as first, Session(engine) as second:
        garmin.process_items_batch(first, committed_users[0], "sleeps", [night("b", hours=8)])
        assert first.in_transaction()
        second.execute(text("SET LOCAL lock_timeout = '2s'"))
        garmin.process_items_batch(second, committed_users[1], "sleeps", [night("b", hours=8)])
        second.commit()
        assert windows(second, committed_users[1]) == [("b", at(0), at(8))]
        first.commit()
