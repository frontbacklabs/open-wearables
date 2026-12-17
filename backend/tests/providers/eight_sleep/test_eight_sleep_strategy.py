from unittest.mock import MagicMock, patch

import pytest

from app.schemas.enums.provider import DEFAULT_PROVIDER_PRIORITY, ProviderName
from app.services.providers.eight_sleep.data_247 import READ_TOOLS
from app.services.providers.eight_sleep.strategy import EightSleepStrategy
from app.services.providers.factory import ProviderFactory
from app.services.providers.mcp_common.client import MCPClient
from app.utils.exceptions import ProviderError


def test_strategy() -> None:
    strategy = ProviderFactory().get_provider("eight_sleep")
    assert isinstance(strategy, EightSleepStrategy)
    assert strategy.name == "eight_sleep"
    assert strategy.display_name == "Eight Sleep"
    assert strategy.api_base_url == "https://public-api.8slp.net/mcp"
    assert strategy.oauth
    assert strategy.data_247
    assert not strategy.workouts
    assert strategy.capabilities.rest_pull
    assert strategy.capabilities.max_historical_days == 30
    assert strategy.coverage.timeseries
    assert strategy.coverage.sleep_fields
    assert ProviderName.from_source_string("eight_sleep sensor") == ProviderName.EIGHT_SLEEP
    assert DEFAULT_PROVIDER_PRIORITY[ProviderName.EIGHT_SLEEP] == 103


@pytest.mark.parametrize(
    "name",
    [
        "create_alarm",
        "update_alarm",
        "delete_alarm",
        "set_pod_power",
        "set_temperature",
        "update_temperature_schedule",
        "unknown",
    ],
)
def test_guard(name: str) -> None:
    oauth = EightSleepStrategy().oauth
    assert oauth is not None
    rpc = MCPClient(MagicMock(), "test", oauth, READ_TOOLS)
    with patch("httpx.stream") as http, patch("app.services.providers.api_client.get_valid_token") as token:
        with pytest.raises(ProviderError, match="not allowed"):
            rpc.call(name)
        http.assert_not_called()
        token.assert_not_called()
