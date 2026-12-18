from collections.abc import Iterator
from datetime import datetime, timedelta

from app.database import DbSession
from app.services.providers.coros import mcp_parse
from app.services.providers.mcp_common.client import Json, MCPClient
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.utils.exceptions import ProviderError

READ_TOOLS = frozenset(
    {
        "querySleepOverview",
        "querySleepStages",
        "querySleepHrv",
        "queryDailyHealthData",
        "queryHeartRateTimeSeries",
        "querySportRecords",
        "queryActivitySummary",
    }
)


class CorosClient(MCPClient):
    interval_ms = 2000

    def __init__(self, db: DbSession, user_id: str, oauth: BaseOAuthTemplate):
        super().__init__(db, user_id, oauth, READ_TOOLS)

    def decode_text(self, content: list[Json]) -> Json:
        return mcp_parse.decode(content)

    def records(self, tool: str, start: datetime, end: datetime) -> Iterator[Json]:
        # Inclusive account days. HR pages cover one day, stages and HRV at most seven.
        first = max(start.date(), end.date() - timedelta(days=29))
        while first <= end.date():
            last = first if tool == "queryHeartRateTimeSeries" else min(first + timedelta(days=6), end.date())
            args: Json = {"startDate": first.strftime("%Y%m%d"), "endDate": last.strftime("%Y%m%d")}
            if tool == "querySportRecords":
                args["limit"] = 100
            seen: set[str] = set()
            while True:
                page = self.call(tool, **args)
                yield from mcp_parse.rows(page)
                token = mcp_parse.cursor(page)
                if not token:
                    break
                if token in seen or len(seen) >= 100:
                    raise ProviderError(self.provider, "Invalid COROS pagination")
                seen.add(token)
                args = {"cursor": token}
            first = last + timedelta(days=1)
