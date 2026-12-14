"""Tests for the one-off re-keying of Whoop cycle rows."""

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType

from sqlalchemy.orm import Session

from app.models import SeriesSample
from app.schemas.enums import HealthScoreCategory, ProviderName
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    HealthScoreFactory,
    SeriesTypeDefinitionFactory,
    SleepDetailsFactory,
    UserFactory,
)

_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "data_migrations" / "rekey_whoop_cycle_days.py"


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("rekey_whoop_cycle_days", _SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


rekey_whoop_cycle_days = _load_module().rekey_whoop_cycle_days


def test_rekeys_cycle_strain_without_moving_raw_samples(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.WHOOP, source="whoop")
    steps = SeriesTypeDefinitionFactory.get_or_create_steps()
    cycle_start = datetime(2026, 10, 1, 21, tzinfo=timezone.utc)
    sleep = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep",
        start_datetime=cycle_start + timedelta(hours=24),
        duration_seconds=8 * 3600,
    )
    SleepDetailsFactory(event_record=sleep, is_nap=False)
    DataPointSeriesFactory(
        data_source=source,
        series_type=steps,
        recorded_at=cycle_start,
        value=8000,
    )
    cycle_strain = HealthScoreFactory(
        data_source=source,
        category=HealthScoreCategory.STRAIN,
        provider=ProviderName.WHOOP,
        recorded_at=cycle_start,
        components={},
    )
    workout_strain = HealthScoreFactory(
        data_source=source,
        category=HealthScoreCategory.STRAIN,
        provider=ProviderName.WHOOP,
        recorded_at=cycle_start + timedelta(minutes=1),
        components={"percent_recorded": 100},
    )
    target = datetime(2026, 10, 2, tzinfo=timezone.utc)

    assert rekey_whoop_cycle_days(db, dry_run=True) == 0
    db.refresh(cycle_strain)
    assert cycle_strain.recorded_at == cycle_start

    moved = rekey_whoop_cycle_days(db, dry_run=False)
    db.expire_all()

    assert moved == 1
    assert cycle_strain.recorded_at == target
    assert workout_strain.recorded_at == cycle_start + timedelta(minutes=1)
    assert db.get(SeriesSample, (source.id, steps.id, cycle_start)) is not None
    assert db.get(SeriesSample, (source.id, steps.id, target)) is None
    assert rekey_whoop_cycle_days(db, dry_run=False) == 0
