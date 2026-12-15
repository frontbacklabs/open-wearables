"""Page-envelope parsing for the Google 24/7 fetchers.

A malformed page must fail its own metric loudly instead of reading as an exhausted
window, which is what let a failed fetch pass as "no data" (#1545).
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock, create_autospec, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.repositories.data_point_series_repository import TypeCounts, WriteCounts
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.providers.google import DataPointsPage
from app.services.providers.google_health.data_247 import GoogleHealth247Data
from app.services.providers.google_health.helpers import parse_page
from app.services.providers.google_health.metrics import METRICS
from app.services.providers.google_health.oauth import GoogleOAuth

USER_ID = str(uuid4())
END = datetime(2026, 9, 3, tzinfo=timezone.utc)
START = datetime(2026, 9, 1, tzinfo=timezone.utc)


@pytest.fixture
def data_247() -> GoogleHealth247Data:
    return GoogleHealth247Data(
        oauth=create_autospec(GoogleOAuth, instance=True),
        connection_repo=create_autospec(UserConnectionRepository, instance=True),
        api_base_url="https://health.googleapis.com",
    )


class TestDataPointsPage:
    """Every shape Google actually returns, taken from stored payloads."""

    @pytest.mark.parametrize(
        ("payload", "expected_points", "expected_rollup", "expected_token"),
        [
            ({"dataPoints": [{"a": 1}], "nextPageToken": "t"}, 1, 0, "t"),
            ({}, 0, 0, None),
            ({"dataPoints": [{"a": 1}]}, 1, 0, None),
            ({"rollupDataPoints": [{"b": 2}]}, 0, 1, None),
            ({"nextPageToken": "t"}, 0, 0, "t"),
            ({"dataPoints": [], "someFutureField": "x"}, 0, 0, None),
        ],
    )
    def test_parses_every_observed_shape(
        self, payload: dict, expected_points: int, expected_rollup: int, expected_token: str | None
    ) -> None:
        page = DataPointsPage.model_validate(payload)

        assert len(page.data_points) == expected_points
        assert len(page.rollup_data_points) == expected_rollup
        assert page.next_page_token == expected_token

    @pytest.mark.parametrize("payload", [None, [], "oops", 42])
    def test_rejects_a_non_object_body(self, payload: object) -> None:
        with pytest.raises(Exception, match="validation error|Input should be"):
            DataPointsPage.model_validate(payload)


class TestParsePage:
    def test_raises_on_a_non_dict_instead_of_ending_the_window(self) -> None:
        with pytest.raises(RuntimeError, match="Malformed .* response: list"):
            parse_page([], "/v4/users/me/dataTypes/heart-rate/dataPoints")

    def test_passes_a_valid_page_through(self) -> None:
        page = parse_page({"dataPoints": [{"a": 1}]}, "/endpoint")

        assert len(page.data_points) == 1


class TestFailureIsolation:
    """One bad response fails its metric; the rest of the chain still syncs."""

    def test_a_malformed_page_does_not_stop_other_metrics(self, data_247: GoogleHealth247Data) -> None:
        db = MagicMock(spec=Session)
        calls: list[str] = []

        def fake_request(*args: object, **kwargs: object) -> object:
            endpoint = kwargs.get("endpoint") or args[6]
            calls.append(endpoint)
            # Only heart-rate comes back malformed.
            return [] if "heart-rate/" in endpoint else {"dataPoints": []}

        with (
            patch(
                "app.services.providers.google_health.data_247.make_authenticated_request",
                autospec=True,
                side_effect=fake_request,
            ),
            patch.object(data_247.sleep, "load_and_save", autospec=True, return_value=0),
            patch.object(data_247.nutrition, "load_and_save", autospec=True, return_value=0),
            patch.object(data_247.settings_repo, "get_data_granularity", autospec=True, return_value=None),
            patch("app.services.providers.google_health.data_247.store_raw_payload", autospec=True),
        ):
            results = data_247.load_and_save_all(db, USER_ID, START, END)

        assert results.rows_written == 0  # nothing had samples, but the run completed
        assert any("heart-rate/" in c for c in calls)
        # The chain kept going past the malformed metric.
        assert len({c for c in calls}) > 1


class TestPerMetricTransactions:
    """Each data type commits on its own, so one failure cannot corrupt or abort the rest."""

    def _run(self, data_247: GoogleHealth247Data, db: MagicMock, failing: str) -> dict:
        def fake_request(*args: object, **kwargs: object) -> object:
            endpoint = kwargs.get("endpoint") or args[6]
            if f"{failing}/" in str(endpoint):
                raise RuntimeError("boom")
            return {"dataPoints": []}

        with (
            patch(
                "app.services.providers.google_health.data_247.make_authenticated_request",
                autospec=True,
                side_effect=fake_request,
            ),
            patch.object(data_247.sleep, "load_and_save", autospec=True, return_value=0),
            patch.object(data_247.nutrition, "load_and_save", autospec=True, return_value=0),
            patch.object(data_247.settings_repo, "get_data_granularity", autospec=True, return_value=None),
            patch("app.services.providers.google_health.data_247.store_raw_payload", autospec=True),
        ):
            return data_247.load_and_save_all(db, USER_ID, START, END)

    def test_a_failing_type_rolls_back_and_the_rest_continue(self, data_247: GoogleHealth247Data) -> None:
        db = MagicMock(spec=Session)

        self._run(data_247, db, failing="heart-rate")

        db.rollback.assert_called()
        assert db.commit.call_count >= 1  # other types still committed

    def test_a_failing_commit_does_not_cascade(self, data_247: GoogleHealth247Data) -> None:
        db = MagicMock(spec=Session)
        db.commit.side_effect = [RuntimeError("commit blew up")] + [None] * 50

        self._run(data_247, db, failing="nothing-fails")

        db.rollback.assert_called()
        # The loop kept going and committed the remaining types rather than aborting.
        assert db.commit.call_count > 1


def test_webhook_persists_each_chunk_and_combines_counts(data_247: GoogleHealth247Data) -> None:
    db = MagicMock(spec=Session)
    middle = datetime(2026, 9, 2, tzinfo=timezone.utc)
    first = TypeCounts(1, 2, START, START)
    second = TypeCounts(3, 4, middle, middle)
    with (
        patch.object(data_247.settings_repo, "get_data_granularity", return_value=None),
        patch.object(data_247, "_native_samples", side_effect=[[MagicMock()], [MagicMock()]]) as build,
        patch(
            "app.services.providers.google_health.data_247.timeseries_service.bulk_create_samples",
            side_effect=[WriteCounts(1, 2, {"heart_rate": first}), WriteCounts(3, 4, {"heart_rate": second})],
        ) as write,
    ):
        result = data_247.sync_data_type(db, USER_ID, "heart-rate", START.replace(microsecond=500000), END)
    assert [call.args[-2:] for call in build.call_args_list] == [
        (START.replace(microsecond=500000), middle),
        (middle, END),
    ]
    assert write.call_count == db.commit.call_count == 2
    assert isinstance(result, WriteCounts)
    assert (int(result), result.inserted, result.updated) == (10, 4, 6)
    assert result.by_type == {"heart_rate": first.merged_with(second)}


def test_endless_pages_stop_at_first_excess_point(data_247: GoogleHealth247Data) -> None:
    pages = 0

    def request(**kwargs: object) -> dict:
        nonlocal pages
        pages += 1
        assert pages <= 3
        return {"dataPoints": [{}], "nextPageToken": str(pages)}

    with (
        patch("app.services.providers.google_health.helpers.GOOGLE_HEALTH_MAX_POINTS_PER_FETCH", 2),
        patch("app.services.providers.google_health.data_247.make_authenticated_request", side_effect=request),
        patch("app.services.providers.google_health.data_247.store_raw_payload"),
        pytest.raises(RuntimeError, match="Google Health fetch exceeded 2 points"),
    ):
        data_247._fetch_points(MagicMock(), USER_ID, "test")
    assert pages == 3


def test_daily_webhook_does_not_write_overlapping_dates_twice(data_247: GoogleHealth247Data) -> None:
    points = [
        {"dailyRestingHeartRate": {"date": {"year": 2026, "month": 9, "day": day}, "beatsPerMinute": 60}}
        for day in (1, 2, 3)
    ]
    with (
        patch.object(data_247.settings_repo, "get_data_granularity", return_value=None),
        patch.object(data_247, "_fetch_points", return_value=points),
        patch(
            "app.services.providers.google_health.data_247.timeseries_service.bulk_create_samples",
            side_effect=[WriteCounts(2, 0), WriteCounts(1, 0)],
        ) as write,
    ):
        data_247.sync_data_type(MagicMock(), USER_ID, "daily-resting-heart-rate", START, END)
    assert [[item.recorded_at.day for item in call.args[1]] for call in write.call_args_list] == [[1, 2], [3]]


@pytest.mark.parametrize("oversized_day", [False, True])
def test_oversized_pull_retries_daily_with_the_same_limit(data_247: GoogleHealth247Data, oversized_day: bool) -> None:
    db = MagicMock(spec=Session)
    points = [
        {"heartRate": {"sampleTime": {"physicalTime": f"2026-09-0{day}T12:00:00Z"}, "beatsPerMinute": 60}}
        for day in (1, 2)
    ]
    module = "app.services.providers.google_health.data_247"
    with (
        patch(f"{module}.METRICS", [metric for metric in METRICS if metric.data_type == "heart-rate"]),
        patch(f"{module}.DAILY_ROLLUP_METRICS", []),
        patch(f"{module}.DERIVED_DAILY_METRICS", []),
        patch.object(data_247.settings_repo, "get_data_granularity", return_value=None),
        patch.object(data_247.sleep, "load_and_save", return_value=0),
        patch.object(data_247, "_scope_granted", return_value=False),
        patch("app.services.providers.google_health.helpers.GOOGLE_HEALTH_MAX_POINTS_PER_FETCH", 1),
        patch(f"{module}.store_raw_payload"),
        patch(
            f"{module}.make_authenticated_request",
            side_effect=[
                {"dataPoints": points},
                {"dataPoints": points[:1]},
                {"dataPoints": points if oversized_day else points[1:]},
            ],
        ) as request,
        patch(f"{module}.timeseries_service.bulk_create_samples", return_value=WriteCounts(1, 0)) as write,
    ):
        result = data_247.load_and_save_all(db, USER_ID, START, END)
    assert request.call_count == 3
    assert write.call_count == result.inserted == (1 if oversized_day else 2)
    assert result.outcomes["heart-rate"].error_codes == (("GoogleHealthPointLimitError",) if oversized_day else ())
