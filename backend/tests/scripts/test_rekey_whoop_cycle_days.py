"""Tests for the one-off re-keying of Whoop cycle rows."""

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType

from sqlalchemy.orm import Session

from app.models import SeriesSample
from app.schemas.enums import ProviderName
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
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


def test_series_sample_rows_rekey_without_a_surrogate_id(db: Session) -> None:
    """series_sample rows are matched by their composite key after the id column is dropped."""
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
        is_daily_total=True,
    )

    moved = rekey_whoop_cycle_days(db, dry_run=False)
    db.expire_all()

    assert moved == 1
    assert db.get(SeriesSample, (source.id, steps.id, datetime(2026, 10, 2, tzinfo=timezone.utc))) is not None
    assert db.query(SeriesSample).filter(SeriesSample.recorded_at == cycle_start).count() == 0
