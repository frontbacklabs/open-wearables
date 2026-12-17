from datetime import UTC, date, datetime, timedelta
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

        def fetch(anchor: date, count: int) -> dict[str, Any]:
            return client.call(
                "get_insights", granularity="day", count=count, include_all_sessions=True, anchor=anchor.isoformat()
            )

        # Only the first answer tells us which local dates the UTC window spans.
        anchor = end_time.astimezone(UTC).date()
        first = start_time.astimezone(UTC).date()
        if start_time > end_time:
            return []
        count = min(31, (anchor - first).days + 1)
        answer = fetch(anchor, count)
        zone = mapping.account_zone(answer) or UTC
        first = start_time.astimezone(zone).date()
        last = end_time.astimezone(zone).date()
        rows = mapping.days(answer)
        if last > anchor:
            rows.extend(mapping.days(fetch(last, (last - anchor).days)))
        anchor -= timedelta(days=count)
        while anchor >= first:
            count = min(31, (anchor - first).days + 1)
            rows.extend(mapping.days(fetch(anchor, count)))
            anchor -= timedelta(days=count)
        return list({row["day"]: row for row in rows if first.isoformat() <= row["day"] <= last.isoformat()}.values())

    def normalize_sleep(self, raw_sleep: dict[str, Any], user_id: str) -> dict[str, Any]:
        try:
            return {"night": mapping.map_day(raw_sleep)}
        except (ValueError, TypeError, KeyError, OverflowError):
            return {}
