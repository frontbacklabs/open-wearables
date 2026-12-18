from unittest.mock import MagicMock, patch

import pytest

from app.schemas.enums.provider import DEFAULT_PROVIDER_PRIORITY, ProviderName
from app.services.providers.coros.client import CorosClient
from app.services.providers.coros.strategy import CorosStrategy
from app.services.providers.factory import ProviderFactory
from app.utils.exceptions import ProviderError


def test_strategy() -> None:
    strategy = ProviderFactory().get_provider("coros")
    assert isinstance(strategy, CorosStrategy)
    assert strategy.name == "coros"
    assert strategy.display_name == "COROS"
    assert strategy.api_base_url == "https://mcp.coros.com/mcp"
    assert strategy.oauth
    assert strategy.workouts
    assert strategy.data_247
    assert strategy.capabilities.rest_pull
    assert strategy.capabilities.max_historical_days == 30
    assert strategy.coverage.workout_fields
    assert strategy.coverage.sleep_fields
    assert strategy.coverage.timeseries
    assert ProviderName.from_source_string("COROS Pace 3") is ProviderName.COROS
    assert DEFAULT_PROVIDER_PRIORITY[ProviderName.COROS] == 104


@pytest.mark.parametrize(
    "name",
    [
        "uploadActivityFile",
        "saveWeight",
        "createTrainingPlan",
        "updateTrainingPlan",
        "createSingleWorkout",
        "updateWorkoutDetails",
        "scheduleWorkout",
        "createScheduledWorkout",
        "updateScheduledWorkout",
        "uploadRouteFile",
        "submitFeedback",
        "downloadActivityFitFiles",
        "queryActivityFitFileDownloadUrls",
        "queryUserInfo",
        "unknown",
    ],
)
def test_refuse_before_http(name: str) -> None:
    client = CorosClient(MagicMock(), "test", MagicMock(provider_name="coros"))
    with patch("httpx.stream") as http, patch("app.services.providers.api_client.get_valid_token") as token:
        with pytest.raises(ProviderError, match="not allowed"):
            client.call(name)
        http.assert_not_called()
        token.assert_not_called()
