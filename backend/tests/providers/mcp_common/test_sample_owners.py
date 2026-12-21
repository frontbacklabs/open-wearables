from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.models import EventRecord, SampleOwner, SeriesSample
from app.repositories.sample_owners import HAS_LEGACY_ID
from app.schemas.enums import SeriesType
from app.services.providers.coros.strategy import CorosStrategy
from app.services.providers.eight_sleep.strategy import EightSleepStrategy
from app.services.providers.mcp_common.sleep import Night, SleepData
from app.services.providers.mcp_common.sleep import Session as Sleep
from app.services.providers.orion_sleep.strategy import OrionSleepStrategy
from tests.factories import UserFactory

START = datetime(2026, 2, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


@pytest.mark.parametrize("strategy", [CorosStrategy, EightSleepStrategy, OrionSleepStrategy])
def test_revise_overlapping_nights(
    db: Session, strategy: type[CorosStrategy | EightSleepStrategy | OrionSleepStrategy]
) -> None:
    user_id = UserFactory().id
    data = strategy().data_247
    assert isinstance(data, SleepData)

    def save(*sessions: Sleep) -> None:
        data._save(db, user_id, [Night(START.date(), None, list(sessions))])
        db.commit()
        db.expunge_all()

    def epochs() -> dict[datetime, str]:
        return dict(db.query(SampleOwner.recorded_at, SampleOwner.owner_id).all())

    first = Sleep("first", START, START + 5 * HOUR)
    first.samples = [(START + i * HOUR, SeriesType.heart_rate, 60) for i in (1, 4)]
    second = Sleep("second", START + 2 * HOUR, START + 7 * HOUR)
    second.samples = [(START + 3 * HOUR, SeriesType.heart_rate, 65)]
    save(first, second)
    a = str(db.query(EventRecord).filter_by(external_id="first").one().id)
    b = str(db.query(EventRecord).filter_by(external_id="second").one().id)
    assert epochs() == {START + HOUR: a, START + 4 * HOUR: a, START + 3 * HOUR: b}

    if HAS_LEGACY_ID:
        # An old worker inserted the last epoch and reassigned the overlapping one after the copy.
        assert dict(db.execute(text("SELECT recorded_at, external_id FROM series_sample")).all()) == epochs()
        db.query(SampleOwner).filter_by(recorded_at=START + 4 * HOUR).delete()
        db.query(SampleOwner).filter_by(recorded_at=START + 3 * HOUR).update({"owner_id": a})
        db.commit()
        db.expunge_all()

    first.end = START + 2 * HOUR
    first.samples = []
    save(first)
    assert epochs() == {START + HOUR: a, START + 3 * HOUR: b}
    assert db.query(SeriesSample).count() == 2

    first.end = START + 6 * HOUR
    first.samples = [(START + 5 * HOUR, SeriesType.heart_rate, 70)]
    save(first)
    assert epochs() == {START + 5 * HOUR: a, START + 3 * HOUR: b}
    assert sorted(row.value for row in db.query(SeriesSample)) == [65, 70]
