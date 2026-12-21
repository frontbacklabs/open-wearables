from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import (
    EventRecord,
    EventRecordAggregate,
    HealthScore,
    SampleOwner,
    SeriesAggregate,
    SeriesSample,
    SleepDetails,
)
from app.repositories.sample_owners import HAS_LEGACY_ID
from app.schemas.enums import ComputedBy, PeriodKind, SeriesType, get_series_type_id
from app.schemas.sync_status import SyncRunContext, SyncScope, SyncSource
from app.services.providers.mcp_common.client import MCPClient
from app.services.providers.orion_sleep.strategy import OrionSleepStrategy
from app.services.summaries_service import summaries_service
from app.utils.context import sync_run_context
from tests.factories import UserFactory

END = datetime(2026, 3, 9, tzinfo=UTC)
DISTURBANCES = get_series_type_id(SeriesType.sleeping_breathing_disturbances)


def test_sync(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]) as call:
        for first in (True, False):
            with sync_run_context(SyncRunContext(run_id="test", source=SyncSource.PULL, scope=SyncScope.LIVE)):
                result = data.load_and_save_all(db, str(user.id), start_time=END, end_time=END, is_first_sync=first)
            assert result.outcomes["sleep"].rows_written == 1
        assert call.call_count == 4
        assert [c.kwargs["count"] for c in call.call_args_list] == [31, 1, 4, 1]
        assert call.call_args_list[1].kwargs["anchor"] == "2026-02-06"
    record = db.query(EventRecord).one()
    assert record.external_id == "main"
    assert record.start_datetime == datetime(2026, 3, 8, 4, tzinfo=UTC)
    assert record.end_datetime == datetime(2026, 3, 8, 11, tzinfo=UTC)
    detail = db.query(SleepDetails).one()
    assert detail.sleep_total_duration_minutes == 405
    assert detail.sleep_time_in_bed_minutes == 420
    assert (
        detail.sleep_deep_minutes,
        detail.sleep_light_minutes,
        detail.sleep_rem_minutes,
        detail.sleep_awake_minutes,
    ) == (70, 255, 80, 15)
    assert detail.sleep_stages
    assert detail.sleep_stages[0]["stage"] == "light"
    assert sorted(float(r.value) for r in db.query(SeriesSample)) == pytest.approx([60 / 405, 60, 61])
    assert sorted(float(r.avg) for r in db.query(SeriesAggregate) if r.avg is not None) == [13, 41]


def test_disturbance_rate_replaces_epochs(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    day["metrics"]["sleep_duration"]["value"] = 360
    flags = [True, True, False, True, False, True]
    day["metrics"]["breathing_disturbances"]["sessions"]["main"] = flags
    rates = db.query(SeriesSample).filter_by(series_type_definition_id=DISTURBANCES)
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        record = db.query(EventRecord.id, EventRecord.start_datetime).one()
        assert rates.one().recorded_at == record.start_datetime
        assert rates.one().value == 0.5
        # Recreate the former grid, including a conflicting row at session start.
        source = rates.one().data_source_id
        rates.delete()
        for i, value in enumerate([1, 0, 0, 1, 0, 1]):
            db.add(
                SeriesSample(
                    data_source_id=source,
                    **({"external_id": str(record.id)} if HAS_LEGACY_ID else {}),
                    series_type_definition_id=DISTURBANCES,
                    recorded_at=record.start_datetime + timedelta(seconds=30 * i),
                    value=value,
                )
            )
        db.flush()
        if not HAS_LEGACY_ID:
            for row in rates:
                db.add(
                    SampleOwner(
                        data_source_id=source,
                        series_type_definition_id=DISTURBANCES,
                        recorded_at=row.recorded_at,
                        owner_id=str(record.id),
                    )
                )
            db.flush()
        for _ in range(2):
            assert data.load_and_save_all(db, str(user.id), end_time=END).outcomes["sleep"].rows_written == 1
            assert rates.one().recorded_at == record.start_datetime
            assert rates.one().value == 0.5


def test_main_and_nap_disturbance_rates(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    day["sessions"].append({"session_id": "nap", "start": "2026-03-08T14:00", "end": "2026-03-08T14:30"})
    # Seven hours across the DST transition, including one hour awake.
    day["metrics"]["sleep_duration"]["sessions"] = {"main": ["light"] * 720 + ["awake"] * 120, "nap": ["rem"] * 60}
    day["metrics"]["breathing_disturbances"]["sessions"] = {"main": [True, False, True], "nap": [True]}
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
    rates = db.query(SeriesSample).filter_by(series_type_definition_id=DISTURBANCES).order_by(SeriesSample.recorded_at)
    assert [float(row.value) for row in rates] == pytest.approx([2 / 6, 2])
    (summary,) = summaries_service.get_sleep_summaries(db, str(user.id), END - timedelta(days=2), END, None, 10).data
    assert summary.avg_breathing_disturbances == pytest.approx(2 / 6)


@pytest.mark.parametrize(("minutes", "flags"), [(None, [True]), (0, [True]), (360, []), (360, [None])])
def test_missing_disturbance_rate(
    db: Session, tools: dict[str, Any], minutes: int | None, flags: list[bool | None]
) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    metrics = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]["metrics"]
    metrics["breathing_disturbances"]["sessions"]["main"] = [False]
    rates = db.query(SeriesSample).filter_by(series_type_definition_id=DISTURBANCES)
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        assert rates.one().value == 0
        metrics["sleep_duration"] = {"value": minutes}
        metrics["breathing_disturbances"]["sessions"]["main"] = flags
        data.load_and_save_all(db, str(user.id), end_time=END)
        assert rates.count() == 0


def test_nap_and_missing_fields(tools: dict[str, Any]) -> None:
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    day["metrics"] = {"hrv": None, "sleep_duration": None}
    day["sessions"].extend(
        [None, {"session_id": "nap", "is_nap": True, "start": "2026-03-08T14:00", "end": "2026-03-08T14:30"}]
    )
    with patch.object(MCPClient, "call", side_effect=lambda name, **kwargs: tools[name]):
        night = data.process_sleep_data(MagicMock(), "test", END, END)[0]["night"]
        assert len(night.sessions) == 2
        assert night.sessions[1].nap
        assert not night.sessions[0].stages
        assert SeriesType.heart_rate_variability_rmssd not in night.averages
    with patch.object(MCPClient, "call", return_value={}):
        assert data.process_sleep_data(MagicMock(), "test", END, END) == []


def test_revised_epochs_score_and_inferred_nap(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]) as call:
        data.load_and_save_all(db, str(user.id), start_time=END - timedelta(days=1), end_time=END)
        assert call.call_args_list[0].kwargs["count"] == 2
        assert call.call_args.kwargs["anchor"] == "2026-03-07"
        day["score"] -= 1
        day["sessions"][0]["start"] = "2026-03-07T23:00:15"
        day["sessions"].append({"session_id": "nap", "start": "2026-03-08T14:00", "end": "2026-03-08T14:30"})
        data.load_and_save_all(db, str(user.id), end_time=END)
    assert db.query(SeriesSample).count() == 2
    assert all(row.recorded_at.second in (15, 45) for row in db.query(SeriesSample))
    assert db.query(HealthScore).filter_by(provider="orion_sleep").one().value == day["score"]
    assert (
        db.query(SleepDetails).filter_by(is_nap=True).one().record_id
        == db.query(EventRecord).filter_by(external_id="nap").one().id
    )


def test_failed_replacement_keeps_prior_epochs(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    day["sessions"][0].update(start="2026-03-08T06:00")
    day["sessions"].append(
        {"session_id": "nap", "start": "2026-03-08T14:00", "end": "2026-03-08T16:00", "is_nap": True}
    )
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        assert (
            db.query(SleepDetails).filter_by(is_nap=False).one().record_id
            == db.query(EventRecord).filter_by(external_id="main").one().id
        )
        with patch(
            "app.services.providers.mcp_common.sleep.timeseries_service.bulk_create_samples", side_effect=RuntimeError
        ):
            result = data.load_and_save_all(db, str(user.id), end_time=END)
        assert result.all_failed
        assert db.query(SampleOwner).count() == 2
        assert db.query(SeriesSample).count() == 2


@pytest.mark.parametrize("archived", [False, True])
def test_shortened_session_and_average_replacement(db: Session, tools: dict[str, Any], archived: bool) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        db.add(
            EventRecordAggregate(
                id=uuid4(),
                record_id=db.query(EventRecord).one().id,
                computed_by=ComputedBy.OPEN_WEARABLES,
                series_type_definition_id=get_series_type_id(SeriesType.heart_rate),
                avg=60,
                count=2,
            )
        )
        db.add(
            SeriesAggregate(
                id=uuid4(),
                data_source_id=db.query(SeriesSample).first().data_source_id,
                period_kind=PeriodKind.DAY,
                period_start=datetime(2026, 3, 7, 5, tzinfo=UTC),
                period_end=datetime(2026, 3, 8, 5, tzinfo=UTC),
                zone_offset="-05:00",
                computed_by=ComputedBy.OPEN_WEARABLES,
                series_type_definition_id=get_series_type_id(SeriesType.heart_rate),
                avg=60,
                count=2,
            )
        )
        db.flush()
        day["sessions"][0]["start"] = "2026-03-08T06:59"
        day["metrics"] = {
            "hrv": {"sessions": {"main": [40]}},
            "sleep_duration": {"sessions": {"main": ["light", "light"]}},
        }
        with patch(
            "app.services.providers.mcp_common.sleep.source_deleted_before",
            return_value=END.date() if archived else None,
        ):
            data.load_and_save_all(db, str(user.id), end_time=END)
    assert db.query(SeriesSample).one().recorded_at == datetime(2026, 3, 8, 10, 59, tzinfo=UTC)
    assert db.query(EventRecordAggregate).filter_by(computed_by=ComputedBy.OPEN_WEARABLES).count() == int(archived)
    assert db.query(SeriesAggregate).filter_by(computed_by=ComputedBy.OPEN_WEARABLES).count() == int(archived)
    assert db.query(SeriesAggregate).filter_by(computed_by=ComputedBy.PROVIDER).one().avg == 13
    assert db.query(SleepDetails).one().sleep_rem_minutes == 0


def test_after_midnight_average_supersedes_epochs(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    day["sessions"][0]["start"] = "2026-03-08T01:00"
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        day["sessions"][0]["end"] = "2026-03-08T06:00"
        day["metrics"] = {"heart_rate": {"value": 62}}
        data.load_and_save_all(db, str(user.id), end_time=END)
        heart_rate = get_series_type_id(SeriesType.heart_rate)
        assert db.query(SeriesSample).filter_by(series_type_definition_id=heart_rate).count() == 0
        averages = db.query(EventRecordAggregate).filter_by(series_type_definition_id=heart_rate)
        assert averages.one().avg == 62
        assert db.query(EventRecordAggregate).filter_by(computed_by=ComputedBy.PROVIDER).count() == 1
        assert db.query(SleepDetails).one().sleep_stages is None
        day["metrics"] = {"heart_rate": {"sessions": {"main": [61]}}}
        data.load_and_save_all(db, str(user.id), end_time=END)
        assert averages.count() == 0
        assert db.query(SeriesSample).filter_by(series_type_definition_id=heart_rate).one().value == 61


def test_multi_session_day_average_preserves_session_samples(db: Session, tools: dict[str, Any]) -> None:
    user = UserFactory()
    data = OrionSleepStrategy().data_247
    assert data is not None
    day = tools["get_insights"]["granularities"]["day"]["data"]["2026-03-08"]
    with patch.object(MCPClient, "call", return_value=tools["get_insights"]):
        data.load_and_save_all(db, str(user.id), end_time=END)
        day["sessions"].append(
            {"session_id": "nap", "start": "2026-03-08T14:00", "end": "2026-03-08T14:30", "is_nap": True}
        )
        day["metrics"] = {"heart_rate": {"value": 62}}
        data.load_and_save_all(db, str(user.id), end_time=END)
    assert (
        db.query(SeriesSample).filter_by(series_type_definition_id=get_series_type_id(SeriesType.heart_rate)).count()
        == 2
    )
    assert db.query(EventRecordAggregate).filter_by(computed_by=ComputedBy.PROVIDER).count() == 0
