from datetime import date, datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pytest_mock import MockerFixture

from app.integrations.celery.tasks import fill_missing_resilience_scores_task as resilience_task
from app.integrations.celery.tasks import fill_missing_sleep_scores_task as sleep_task
from app.repositories.data_point_series_repository import WriteCounts


@pytest.mark.parametrize("task", [sleep_task, resilience_task])
def test_score_fills_notify_once_per_user_only_for_rows_committed(task: SimpleNamespace, mocker: MockerFixture) -> None:
    mocker.patch.object(task.settings, "ow_scores_enabled", True)
    session = mocker.patch.object(task, "SessionLocal").return_value.__enter__.return_value
    complete = mocker.patch("app.services.outgoing_webhooks.events.on_sync_completed", autospec=True)
    bulk_create = mocker.patch.object(
        task.health_score_service, "bulk_create", side_effect=[WriteCounts(2, 0), WriteCounts(0, 0), WriteCounts(1, 0)]
    )
    first = date(2026, 3, 20)
    second = date(2026, 3, 21)
    candidates = [("changed", first), ("changed", second), ("conflict", first), ("rolled-back", first)]
    if task is sleep_task:
        session.execute.return_value.fetchall.return_value = [
            (user, uuid4(), uuid4(), day, datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc))
            for user, day in candidates
        ]
        mocker.patch.object(
            task.sleep_score_service, "build_internal_sleep_scores", side_effect=lambda db, user, sessions: sessions
        )
    else:
        session.execute.return_value.fetchall.return_value = candidates
        score = SimpleNamespace(hrv_cv=20, days_counted=5, metric_type="rmssd", resilience_score=50)
        mocker.patch.object(
            task.resilience_score_service,
            "get_hrv_cv_scores_for_date_range",
            side_effect=lambda db, user, days: dict.fromkeys(days, score),
        )

    def notify(**kwargs: object) -> None:
        assert session.commit.call_count == 1

    complete.side_effect = notify
    session.commit.side_effect = [None, None, RuntimeError("test: write failed")]
    run = task.fill_missing_sleep_scores if task is sleep_task else task.fill_missing_resilience_scores
    assert run() == {"saved": 2, "skipped": 2}
    assert bulk_create.call_count == 3
    session.rollback.assert_called_once()
    complete.assert_called_once()
    assert complete.call_args.kwargs["user_id"] == "changed"
    assert complete.call_args.kwargs["items_processed"] == 2
    assert complete.call_args.kwargs["metadata"] == {"operation": run.__name__}
