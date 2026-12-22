from datetime import UTC, datetime, timedelta

import pytest
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.repositories.repositories import SourceRanking
from app.schemas.enums import ProviderName
from app.services.priority_service import priority_service
from app.services.summaries_service import SummariesService


@pytest.mark.parametrize("kind", ["activity", "recovery"])
@pytest.mark.parametrize(
    ("providers", "values", "expected"),
    [
        (["oura", "coros"], [None, 1], None),
        (["oura", "coros", "garmin"], [None, 1, 2], 2),
        (["coros", "oura"], [None, 1], 1),
        (["coros"], [1], 1),
        (["oura", "garmin"], [None, 1], 1),
        (["coros", "coros"], [None, 1], 1),
    ],
)
def test_summary_donors(
    db: Session,
    mocker: MockerFixture,
    kind: str,
    providers: list[str],
    values: list[int | None],
    expected: int | None,
) -> None:
    service = SummariesService()
    ranking = SourceRanking({ProviderName(p): i for i, p in enumerate(providers)}, {})
    mocker.patch.object(priority_service, "get_source_ranking", return_value=ranking)
    mocker.patch("app.services.summaries_service.days_from_samples", return_value=False)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(days=1)
    metric = "steps_sum" if kind == "activity" else "recovery_score"
    rows = [
        {
            f"{kind}_date": start.date(),
            "provider": provider,
            "source": provider,
            "device_model": str(i),
            "device_type": "watch",
            metric: values[i],
        }
        for i, provider in enumerate(providers)
    ]
    if kind == "activity":
        mocker.patch("app.services.summaries_service.daily_activity", return_value=rows)
        mocker.patch.object(service, "_add_workout_only_days", return_value=rows)
        [winner] = service._activity_days(db, "test", start, end)
    else:
        mocker.patch.object(service.event_record_repo, "night_values", return_value={})
        mocker.patch.object(service.series_aggregate_repo, "day_values", return_value={})
        mocker.patch.object(service.event_record_repo, "daily_sleep_totals", return_value=[])
        mocker.patch.object(service.health_score_repo, "get_recovery_scores", return_value=rows)
        [winner] = service._recovery_days(db, "test", start, end)
    assert winner["provider"] == providers[0]
    assert winner["device_model"] == "0"
    assert winner[metric] == expected
