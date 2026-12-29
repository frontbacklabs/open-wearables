"""A night Oura sends again, whole or split, under the same or a new id, is stored once."""

from datetime import datetime, timedelta, timezone
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, User
from app.schemas.enums import EventCategory, ProviderName
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.schemas.model_crud.activities.sleep import SleepStage
from app.services.event_record_service import event_record_service
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.strategy import OuraStrategy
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


def _stored(db: Session, user: User) -> list[tuple[int, int, int | None, int | None, int]]:
    db.expire_all()
    rows = (
        db.query(EventRecord)
        .join(DataSource, EventRecord.data_source_id == DataSource.id)
        .filter(DataSource.user_id == user.id)
        .order_by(EventRecord.start_datetime)
    )
    return [
        (
            int((row.start_datetime - BASE).total_seconds() // 60),
            int((row.end_datetime - BASE).total_seconds() // 60),
            row.sleep_detail.sleep_total_duration_minutes,
            row.sleep_detail.sleep_time_in_bed_minutes,
            len(row.sleep_detail.sleep_stages or []),
        )
        for row in rows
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


@pytest.mark.parametrize("night_first", [True, False])
def test_short_session_inside_a_night_does_not_replace_it(db: Session, user: User, night_first: bool) -> None:
    def item(external_id: str, start: int, end: int) -> dict[str, Any]:
        return {
            "id": external_id,
            "type": "long_sleep",
            "bedtime_start": _at(start).isoformat(),
            "bedtime_end": _at(end).isoformat(),
            "time_in_bed": (end - start) * 60,
            "total_sleep_duration": (end - start) * 60,
            "sleep_phase_5_min": "2" * ((end - start) // 5),
        }

    data = cast(Oura247Data, OuraStrategy().data_247)
    sessions = [item("night", 0, 480), item("short", 200, 230)]
    for _ in range(3):
        raw = sessions if night_first else sessions[::-1]
        data.save_sleep_data(db, str(user.id), data.normalize_sleeps(raw, str(user.id)))
        assert _stored(db, user) == [(0, 480, 480, 480, 1)]
