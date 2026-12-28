"""Merging overlapping sleep sessions without stage intervals. All times and values are invented."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, SleepDetails
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.services.event_record_service import event_record_service
from tests.factories import UserFactory

T0 = datetime(2025, 3, 10, 22, tzinfo=timezone.utc)


def save(
    db: Session, user_id: str, start: float, end: float, deep: int | None, light: int | None, total: int | None
) -> EventRecord:
    record = EventRecordCreate(
        id=uuid4(),
        category=EventCategory.SLEEP,
        type="sleep_session",
        source_name="Oura",
        source="oura",
        provider="oura",
        user_id=user_id,
        start_datetime=T0 + timedelta(hours=start),
        end_datetime=T0 + timedelta(hours=end),
        duration_seconds=int((end - start) * 3600),
    )
    detail = EventRecordDetailCreate(
        record_id=record.id,
        sleep_total_duration_minutes=total,
        sleep_deep_minutes=deep,
        sleep_light_minutes=light,
        sleep_time_in_bed_minutes=int((end - start) * 60),
    )
    return event_record_service.create_or_merge_sleep(db, user_id, record, detail, 60)


@pytest.mark.parametrize("longer_first", [True, False])
def test_overlapping_sessions_count_the_shared_time_once(db: Session, longer_first: bool) -> None:
    """The shorter one's first of 3 hours lies in the longer one, so two thirds of its minutes are added."""
    user = UserFactory()
    sessions = [(0, 6, 60, 290, 350), (5, 8, 31, 140, 171)]
    for session in sessions if longer_first else sessions[::-1]:
        merged = save(db, user.id, *session)

    db.expire_all()
    details = db.get(SleepDetails, merged.id)
    assert details is not None
    # 60 + 20.67, 290 + 93.33 and 350 + 114
    assert (details.sleep_deep_minutes, details.sleep_light_minutes) == (81, 383)
    assert details.sleep_total_duration_minutes == 464
    assert (details.sleep_rem_minutes, details.sleep_awake_minutes) == (None, None)


def test_a_session_inside_another_adds_nothing(db: Session) -> None:
    user = UserFactory()
    save(db, user.id, 0, 8, 90, 360, 450)
    merged = save(db, user.id, 1, 5, 50, 180, 230)

    db.expire_all()
    details = db.get(SleepDetails, merged.id)
    assert details is not None
    assert (details.sleep_deep_minutes, details.sleep_light_minutes) == (90, 360)
    assert details.sleep_total_duration_minutes == 450


def test_adjacent_sessions_are_still_added_up(db: Session) -> None:
    user = UserFactory()
    save(db, user.id, 0, 4, 30, 200, 230)
    merged = save(db, user.id, 4, 8, None, 220, 220)

    db.expire_all()
    details = db.get(SleepDetails, merged.id)
    assert details is not None
    assert (details.sleep_deep_minutes, details.sleep_light_minutes) == (30, 420)
    assert details.sleep_total_duration_minutes == 450
