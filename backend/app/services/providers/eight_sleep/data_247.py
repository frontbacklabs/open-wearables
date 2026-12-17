from datetime import UTC, datetime
from typing import Any

from app.database import DbSession
from app.services.providers.eight_sleep import mapping
from app.services.providers.mcp_common.client import MCPClient
from app.services.providers.mcp_common.sleep import SleepData

READ_TOOLS = frozenset(
    {"get_sleep_days", "get_sleep_sessions", "get_sleep_session", "get_device_status", "get_temperature_settings"}
)


class EightSleep247Data(SleepData):
    display_name = "Eight Sleep"

    def get_sleep_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        client = MCPClient(db, user_id, self.oauth, READ_TOOLS)
        zone = mapping.account_zone(client.call("get_device_status"))
        dates = dict(
            start_date=start_time.astimezone(zone or UTC).date().isoformat(),
            end_date=end_time.astimezone(zone or UTC).date().isoformat(),
        )
        return mapping.days(zone, client.call("get_sleep_days", **dates), client.call("get_sleep_sessions", **dates))

    def normalize_sleep(self, raw_sleep: dict[str, Any], user_id: str) -> dict[str, Any]:
        try:
            return {"night": mapping.map_day(raw_sleep)}
        except (ValueError, TypeError, KeyError, OverflowError):
            return {}
