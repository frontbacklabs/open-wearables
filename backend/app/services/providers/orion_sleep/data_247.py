from datetime import datetime, timedelta
from typing import Any

from app.database import DbSession
from app.services.providers.mcp_common.client import MCPClient
from app.services.providers.mcp_common.sleep import SleepData
from app.services.providers.orion_sleep import mapping

READ_TOOLS = frozenset({"get_insights", "list_devices", "get_device_state", "get_sleep_configuration"})


class OrionSleep247Data(SleepData):
    display_name = "Orion Sleep"

    def get_sleep_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[dict[str, Any]]:
        client = MCPClient(db, user_id, self.oauth, READ_TOOLS)
        anchor = end_time.date()
        rows = []
        while anchor >= start_time.date():
            count = min(31, (anchor - start_time.date()).days + 1)
            answer = client.call(
                "get_insights", granularity="day", count=count, include_all_sessions=True, anchor=anchor.isoformat()
            )
            rows.extend(mapping.days(answer))
            anchor -= timedelta(days=count)
        return rows

    def normalize_sleep(self, raw_sleep: dict[str, Any], user_id: str) -> dict[str, Any]:
        try:
            return {"night": mapping.map_day(raw_sleep)}
        except (ValueError, TypeError, KeyError, OverflowError):
            return {}
