from unittest.mock import MagicMock, patch

import pytest

from app.schemas.enums.provider import DEFAULT_PROVIDER_PRIORITY, ProviderName
from app.services.providers.factory import ProviderFactory
from app.services.providers.mcp_common.client import MCPClient
from app.services.providers.orion_sleep.data_247 import READ_TOOLS
from app.services.providers.orion_sleep.strategy import OrionSleepStrategy
from app.utils.exceptions import ProviderError


def test_strategy() -> None:
    strategy = ProviderFactory().get_provider("orion_sleep")
    assert isinstance(strategy, OrionSleepStrategy)
    assert strategy.name == "orion_sleep"
    assert strategy.display_name == "Orion Sleep"
    assert strategy.api_base_url == "https://mcp.orionsleep.com"
    assert strategy.oauth
    assert strategy.data_247
    assert not strategy.workouts
    assert strategy.capabilities.rest_pull
    assert strategy.capabilities.max_historical_days == 30
    assert strategy.coverage.timeseries
    assert strategy.coverage.sleep_fields
    assert ProviderName.from_source_string("orion_sleep sensor") == ProviderName.ORION_SLEEP
    assert DEFAULT_PROVIDER_PRIORITY[ProviderName.ORION_SLEEP] == 102


@pytest.mark.parametrize(
    "name",
    [
        "set_zone",
        "set_zones",
        "start_thermal_relief",
        "cancel_thermal_relief",
        "update_device_settings",
        "set_away",
        "assign_zone",
        "swap_zones",
        "split_zones",
        "update_sleep_schedules",
        "override_sleep_schedule_tonight",
        "revert_sleep_schedule_override",
        "rate_sleep_sessions",
        "act_on_intelligence_changes",
        "schedule_timeline_event",
        "cancel_timeline_events",
        "unknown",
    ],
)
def test_guard(name: str) -> None:
    oauth = OrionSleepStrategy().oauth
    assert oauth is not None
    rpc = MCPClient(MagicMock(), "test", oauth, READ_TOOLS)
    with patch("httpx.stream") as http, patch("app.services.providers.api_client.get_valid_token") as token:
        with pytest.raises(ProviderError, match="not allowed"):
            rpc.call(name)
        http.assert_not_called()
        token.assert_not_called()
