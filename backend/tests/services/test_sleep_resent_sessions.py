"""A night Oura sends again, whole or split, under the same or a new id, is stored once."""

from datetime import datetime, timedelta, timezone
from itertools import pairwise
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, EventRecordAggregate, User
from app.schemas.enums import EventCategory, ProviderName
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.schemas.model_crud.activities.sleep import SleepStage
from app.services.event_record_service import event_record_service
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.strategy import OuraStrategy
from app.utils.sleep_overlap import SleepCoveredError
from tests.factories import DataSourceFactory, UserFactory

BASE = datetime(2026, 3, 10, 22, 0, tzinfo=timezone.utc)
THRESHOLD = 120

# id, start and end in minutes after BASE
Session_ = tuple[str, int, int]
FIRST: Session_ = ("first", 0, 180)
SECOND: Session_ = ("second", 230, 480)
# start, end, asleep, in bed, stages
SPLIT_NIGHT = [(0, 480, 410, 430, 6)]


def _at(minutes: int) -> datetime:
    return BASE + timedelta(minutes=minutes)


@pytest.fixture
def user(db: Session) -> User:
    user = UserFactory()
    DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")
    return user


def _deliver(db: Session, user: User, session: Session_, **kwargs: Any) -> None:
    """Ten minutes awake, then light and deep sleep in equal parts."""
    external_id, start, end = session
    middle = start + 10 + (end - start - 10) // 2
    record = EventRecordCreate(
        id=uuid4(),
        category=EventCategory.SLEEP,
        type="sleep_session",
        source_name="Oura",
        device_model=None,
        duration_seconds=(end - start) * 60,
        start_datetime=_at(start),
        end_datetime=_at(end),
        zone_offset="+00:00",
        external_id=external_id,
        source="oura",
        provider="oura",
        user_id=str(user.id),
    )
    detail = EventRecordDetailCreate(
        record_id=record.id,
        sleep_total_duration_minutes=end - start - 10,
        sleep_time_in_bed_minutes=end - start,
        sleep_awake_minutes=10,
        sleep_light_minutes=middle - start - 10,
        sleep_deep_minutes=end - middle,
        sleep_rem_minutes=0,
        is_nap=False,
        sleep_stages=[
            SleepStage(stage="awake", start_time=_at(start), end_time=_at(start + 10)),
            SleepStage(stage="light", start_time=_at(start + 10), end_time=_at(middle)),
            SleepStage(stage="deep", start_time=_at(middle), end_time=_at(end)),
        ],
    )
    event_record_service.create_or_merge_sleep(
        db, str(user.id), record, detail, THRESHOLD, **{"replace_resent": True, **kwargs}
    )


def _sync(db: Session, user: User, sessions: list[Session_]) -> None:
    """One Oura response, asleep throughout; the lowest heart rate is the length in minutes."""
    raw = [
        {
            "id": external_id,
            "type": "long_sleep",
            "bedtime_start": _at(start).isoformat(),
            "bedtime_end": _at(end).isoformat(),
            "time_in_bed": (end - start) * 60,
            "total_sleep_duration": (end - start) * 60,
            "sleep_phase_30_sec": "2" * ((end - start) * 2),
            "lowest_heart_rate": end - start,
        }
        for external_id, start, end in sessions
    ]
    data = cast(Oura247Data, OuraStrategy().data_247)
    data.save_sleep_data(db, str(user.id), data.normalize_sleeps(raw, str(user.id)))


def _rows(db: Session, user: User) -> list[EventRecord]:
    db.expire_all()
    return (
        db.query(EventRecord)
        .join(DataSource, EventRecord.data_source_id == DataSource.id)
        .filter(DataSource.user_id == user.id)
        .order_by(EventRecord.start_datetime)
        .all()
    )


def _ids(db: Session, user: User) -> list[str | None]:
    return [row.external_id for row in _rows(db, user)]


def _lowest_heart_rates(db: Session, user: User) -> list[int]:
    ids = [row.id for row in _rows(db, user)]
    return [int(row.avg) for row in db.query(EventRecordAggregate).filter(EventRecordAggregate.record_id.in_(ids))]


def _stored(db: Session, user: User) -> list[tuple[int, int, int | None, int | None, int]]:
    return [
        (
            int((row.start_datetime - BASE).total_seconds() // 60),
            int((row.end_datetime - BASE).total_seconds() // 60),
            row.sleep_detail.sleep_total_duration_minutes,
            row.sleep_detail.sleep_time_in_bed_minutes,
            len(row.sleep_detail.sleep_stages or []),
        )
        for row in _rows(db, user)
    ]


@pytest.mark.parametrize("order", [(FIRST, SECOND), (SECOND, FIRST)])
def test_split_night_is_the_same_after_every_sync(db: Session, user: User, order: tuple[Session_, Session_]) -> None:
    for _ in range(4):
        for session in order:
            _deliver(db, user, session)
        assert _stored(db, user) == SPLIT_NIGHT


@pytest.mark.parametrize("session", [FIRST, SECOND])
def test_one_half_sent_again_keeps_the_other(db: Session, user: User, session: Session_) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    _deliver(db, user, session)
    assert _stored(db, user) == SPLIT_NIGHT


@pytest.mark.parametrize(("start", "end"), [(0, 480), (5, 470), (-10, 490)])
def test_night_under_a_new_id_replaces_the_stored_one(db: Session, user: User, start: int, end: int) -> None:
    _deliver(db, user, ("old", 0, 480))
    for _ in range(3):
        _deliver(db, user, ("new", start, end))
        assert _stored(db, user) == [(start, end, end - start - 10, end - start, 3)]


def test_replaced_night_takes_the_new_id(db: Session, user: User) -> None:
    _deliver(db, user, ("old", 0, 480))
    _deliver(db, user, ("new", 5, 470))
    db.expire_all()
    row = db.query(EventRecord).join(DataSource).filter(DataSource.user_id == user.id).one()
    assert row.external_id == "new"


def test_half_under_a_new_id_replaces_only_that_half(db: Session, user: User) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    for _ in range(3):
        _deliver(db, user, FIRST)
        _deliver(db, user, ("second-again", 232, 478))
        assert _stored(db, user) == [(0, 478, 406, 426, 6)]


def test_whole_night_replaced_by_two_halves(db: Session, user: User) -> None:
    _deliver(db, user, ("whole", 0, 480))
    _deliver(db, user, SECOND)
    for _ in range(3):
        _deliver(db, user, FIRST)
        _deliver(db, user, SECOND)
    assert _stored(db, user) == SPLIT_NIGHT


def test_copies_piled_up_earlier_go_with_the_next_delivery(db: Session, user: User) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    row = db.query(EventRecord).join(DataSource).filter(DataSource.user_id == user.id).one()
    row.sleep_detail.sleep_stages = [stage for stage in row.sleep_detail.sleep_stages for _ in range(5)]
    row.sleep_detail.sleep_time_in_bed_minutes = 9000
    db.commit()
    _deliver(db, user, SECOND)
    assert _stored(db, user) == SPLIT_NIGHT


def test_sessions_sharing_under_half_still_merge(db: Session, user: User) -> None:
    _deliver(db, user, ("early", 0, 300))
    _deliver(db, user, ("late", 240, 480))
    ((start, end, _, in_bed, stages),) = _stored(db, user)
    assert (start, end, in_bed, stages) == (0, 480, 480, 6)


def test_other_providers_keep_merging(db: Session, user: User) -> None:
    _deliver(db, user, ("old", 0, 480), replace_resent=False)
    _deliver(db, user, ("new", 0, 480), replace_resent=False)
    assert _stored(db, user)[0][4] == 6


def test_part_of_a_stored_night_leaves_it_alone(db: Session, user: User) -> None:
    _deliver(db, user, ("night", 0, 480))
    with pytest.raises(SleepCoveredError):
        _deliver(db, user, ("part", 200, 230))
    assert _stored(db, user) == [(0, 480, 470, 480, 3)]
    assert _ids(db, user) == ["night"]


def test_same_id_may_shrink_a_night(db: Session, user: User) -> None:
    _deliver(db, user, ("night", 0, 480))
    _deliver(db, user, ("night", 0, 200))
    assert _stored(db, user) == [(0, 200, 190, 200, 3)]


def test_part_of_one_session_leaves_the_split_night_alone(db: Session, user: User) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    with pytest.raises(SleepCoveredError):
        _deliver(db, user, ("part", 300, 330))
    assert _stored(db, user) == SPLIT_NIGHT


@pytest.mark.parametrize("again", [("first", 0, 290), ("first-again", 0, 290)])
def test_time_shared_with_a_kept_session_counts_once(db: Session, user: User, again: Session_) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    _deliver(db, user, again)
    # 290 minutes delivered, ten of them awake, and the 190 after them from the second session
    assert _stored(db, user) == [(0, 480, 470, 480, 5)]
    stages = _rows(db, user)[0].sleep_detail.sleep_stages
    assert all(a["end_time"] <= b["start_time"] for a, b in pairwise(stages))


def test_replaced_id_is_not_kept(db: Session, user: User) -> None:
    _deliver(db, user, FIRST)
    _deliver(db, user, SECOND)
    _deliver(db, user, ("second-again", 232, 478))
    assert _ids(db, user) == ["second-again"]


class TestCreatedEvent:
    @pytest.fixture
    def announce(self, mocker: MockerFixture) -> MagicMock:
        return mocker.patch("app.services.event_record_service.on_sleep_created", autospec=True)

    def test_night_after_a_part_of_it_is_announced_under_its_own_id(
        self, db: Session, user: User, announce: MagicMock
    ) -> None:
        _deliver(db, user, ("part", 200, 230))
        _deliver(db, user, ("night", 0, 480))
        assert _stored(db, user) == [(0, 480, 470, 480, 3)]
        first, second = (call.kwargs for call in announce.call_args_list)
        # The event is deduplicated by record id
        assert first["record_id"] != second["record_id"] == _rows(db, user)[0].id
        assert (second["start_time"], second["duration_seconds"]) == (_at(0).isoformat(), 480 * 60)
        _deliver(db, user, ("night", 0, 480))
        assert announce.call_count == 2

    def test_resent_night_is_not_announced_again(self, db: Session, user: User, announce: MagicMock) -> None:
        _deliver(db, user, ("old", 0, 480))
        _deliver(db, user, ("new", 5, 470))
        assert announce.call_count == 1

    def test_longer_session_in_the_same_window_keeps_the_record(
        self, db: Session, user: User, announce: MagicMock
    ) -> None:
        _deliver(db, user, ("part", 0, 40))
        _deliver(db, user, ("other", 150, 300))
        _deliver(db, user, ("whole", 0, 100))
        assert _stored(db, user) == [(0, 300, 230, 250, 6)]
        assert announce.call_count == 2

    def test_session_values_move_to_the_night(self, db: Session, user: User) -> None:
        _sync(db, user, [("part", 200, 230)])
        _deliver(db, user, ("night", 0, 480))  # Carries no heart rate of its own
        assert _lowest_heart_rates(db, user) == [30]


class TestOneSync:
    @pytest.mark.parametrize("night_first", [True, False])
    def test_part_of_a_night_does_not_replace_it(self, db: Session, user: User, night_first: bool) -> None:
        sessions = [("night", 0, 480), ("part", 200, 230)]
        for _ in range(3):
            _sync(db, user, sessions if night_first else sessions[::-1])
            assert _stored(db, user) == [(0, 480, 480, 480, 1)]
            assert _ids(db, user) == ["night"]

    def test_values_of_a_covered_part_stay_out_of_the_night(
        self, db: Session, user: User, caplog: pytest.LogCaptureFixture
    ) -> None:
        _sync(db, user, [("night", 0, 480), ("part", 200, 230)])
        assert _lowest_heart_rates(db, user) == [480]
        assert "Error saving sleep record" not in caplog.text

    @pytest.mark.parametrize("order", [(FIRST, SECOND), (SECOND, FIRST)])
    def test_night_split_in_two_is_right_after_one_sync(
        self, db: Session, user: User, order: tuple[Session_, Session_]
    ) -> None:
        _sync(db, user, [("whole", 0, 480)])
        for _ in range(3):
            _sync(db, user, list(order))
            assert _stored(db, user) == [(0, 480, 430, 430, 2)]

    def test_session_goes_to_the_row_that_holds_it(self, db: Session, user: User) -> None:
        # Stored as a + b and c + d, because d came before c: b is in the first row, but near the second
        sessions = [("a", 0, 200), ("b", 210, 340), ("d", 500, 600), ("c", 400, 480)]
        _sync(db, user, sessions)
        stored = _stored(db, user)
        assert sum(in_bed or 0 for _, _, _, in_bed, _ in stored) == 510
        for _ in range(3):
            _sync(db, user, sessions)
            assert _stored(db, user) == stored

    @pytest.mark.parametrize("new_id", ["new", "b"])
    @pytest.mark.parametrize(
        "stored",
        [
            [("a", 0, 200), ("b", 330, 600)],
            [("a", 0, 60), ("b", 200, 600)],
            [("b", 0, 400), ("a", 540, 600)],
            [("a", 0, 200), ("b", 210, 340), ("d", 500, 600), ("c", 400, 480)],
        ],
    )
    def test_night_stored_as_two_rows_and_sent_as_one_is_one_row(
        self, db: Session, user: User, stored: list[Session_], new_id: str
    ) -> None:
        _sync(db, user, stored)
        assert len(_rows(db, user)) == 2
        for _ in range(2):
            _sync(db, user, [(new_id, 0, 600)])
            assert _stored(db, user) == [(0, 600, 600, 600, 1)]
        assert _lowest_heart_rates(db, user) == [600]

    @pytest.mark.parametrize("kept_last", [True, False])
    def test_session_kept_from_a_second_row_joins_the_night(self, db: Session, user: User, kept_last: bool) -> None:
        kept, joined = ("d", 450, 600), ("new", 0, 400)
        _sync(db, user, [("a", 0, 200), ("c", 330, 400), kept])
        assert len(_rows(db, user)) == 2
        for _ in range(2):
            _sync(db, user, [joined, kept] if kept_last else [kept, joined])
            assert _stored(db, user) == [(0, 600, 550, 550, 2)]

    @pytest.mark.parametrize(
        ("stored", "sent", "asleep"),
        [
            # Both overlap a little, and only the second was sent last
            ([("b", 240, 480)], [("a", 0, 300), ("b", 240, 480)], 480),
            # Cut at other times
            ([("a", 0, 250), ("b", 260, 600)], [("c", 0, 270), ("d", 280, 600)], 590),
            ([("a", 0, 107), ("b", 135, 189), ("c", 196, 274)], [("d", 0, 54), ("e", 59, 169), ("f", 174, 274)], 264),
            # The first is only a part of what is stored until the second has replaced it
            ([("a", 0, 600)], [("b", 0, 100), ("c", 250, 600)], 450),
            # Every part is less than half of the stored night
            ([("a", 0, 600)], [("b", 0, 200), ("c", 205, 400), ("d", 405, 600)], 590),
            ([("a", 0, 185), ("b", 191, 369), ("c", 351, 523)], [("d", 0, 185), ("e", 191, 369), ("f", 351, 523)], 517),
        ],
    )
    def test_sessions_sent_together_do_not_replace_each_other(
        self, db: Session, user: User, stored: list[Session_], sent: list[Session_], asleep: int
    ) -> None:
        _sync(db, user, stored)
        for sessions in (sent, sent, sent[::-1], sent):
            _sync(db, user, sessions)
            [row] = _stored(db, user)
            assert row[:4] == (sent[0][1], sent[-1][2], asleep, asleep)

    def test_time_stored_by_two_overlapping_sessions_counts_once(self, db: Session, user: User) -> None:
        _sync(db, user, [("a", 0, 200), ("b", 180, 400), ("c", 430, 600)])
        _sync(db, user, [("c", 430, 600)])
        assert _stored(db, user)[0][:4] == (0, 600, 570, 570)

    def test_session_moved_under_its_id_leaves_no_copy(self, db: Session, user: User) -> None:
        _sync(db, user, [("other", 0, 100), ("moved", 800, 1000)])
        _sync(db, user, [("moved", 0, 300)])
        assert all(end <= 300 for _, end, *_ in _stored(db, user))

    def test_rows_come_back_when_the_delivery_is_not_stored(self, db: Session, user: User) -> None:
        _deliver(db, user, ("no stages", 0, 600), merge_adjacent=False)
        [row] = _rows(db, user)
        row.sleep_detail.sleep_stages = None
        db.commit()
        _deliver(db, user, ("part", 100, 200), merge_adjacent=False)
        _deliver(db, user, ("night", 300, 580), merge_adjacent=False)
        before = _stored(db, user)
        _deliver(db, user, ("night", 0, 600))
        db.commit()
        assert _stored(db, user) == before

    def test_session_in_a_gap_of_the_night_adds_its_time_in_bed(self, db: Session, user: User) -> None:
        for _ in range(3):
            _sync(db, user, [("a", 0, 90), ("c", 190, 480), ("b", 140, 180)])
            assert _stored(db, user) == [(0, 480, 420, 420, 3)]

    def test_three_sessions_with_the_longest_between_are_one_night(self, db: Session, user: User) -> None:
        for _ in range(3):
            _sync(db, user, [("a", 0, 60), ("b", 100, 400), ("c", 450, 520)])
            assert _stored(db, user) == [(0, 520, 430, 430, 3)]
