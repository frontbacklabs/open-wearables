from datetime import datetime, timedelta

from app.database import DbSession
from app.repositories.coros_sources import reconcile_samples
from app.schemas.sync_status import SyncScope
from app.services.providers.coros import mapping, mcp_parse
from app.services.providers.coros.client import CorosClient
from app.services.providers.mcp_common.sleep import Night, Session, SleepData
from app.services.providers.sync_247_result import Sync247Result
from app.services.timeseries_service import timeseries_service
from app.utils.context import sync_run_var


class Coros247Data(SleepData):
    display_name = "COROS"

    def get_sleep_data(
        self, db: DbSession, user_id: str, start_time: datetime, end_time: datetime
    ) -> list[mapping.Row]:
        client = CorosClient(db, user_id, self.oauth)
        overview = list(client.records("querySleepOverview", start_time, end_time))
        stages = []
        for row in client.records("querySleepStages", start_time, end_time):
            entries = row.get("stages")
            if isinstance(entries, list):
                stages.extend(
                    {**entry, "timezone": entry.get("timezone") or entry.get("timeZone") or row.get("timezone")}
                    for entry in entries
                    if isinstance(entry, dict)
                )
            elif "stage" in row:
                stages.append(row)
        # Stage pages may have no wake-date key. Match by actual session bounds.
        return [{**row, "stages": stages or row.get("stages")} for row in overview]

    def normalize_sleep(self, raw_sleep: mapping.Row, user_id: str) -> mapping.Row:
        wake = mapping.day(raw_sleep)
        if not wake:
            return {}
        night = Night(wake, mapping.zone(raw_sleep), score=mapping.number(raw_sleep.get("sleepScore"), 100))
        night.sessions = [Session(**fields) for fields in mapping.sessions(raw_sleep, wake)]
        return {"night": night}

    def load_and_save_all(
        self,
        db: DbSession,
        user_id: str,
        start_time: datetime | str | None = None,
        end_time: datetime | str | None = None,
        is_first_sync: bool = False,
    ) -> Sync247Result:
        start, end = self.resolve_window(start_time, end_time, default_days=30 if is_first_sync else 2)
        context = sync_run_var.get()
        if context and context.scope == SyncScope.LIVE:
            start = end - timedelta(days=30) if is_first_sync else min(start, end - timedelta(days=2))
        start = max(start, end - timedelta(days=30))
        run = self.sync_run(db, user_id)
        model = None
        with run.step("sleep", commit=True) as step:
            model = CorosClient(db, user_id, self.oauth).device_model("queryDevices")
            nights = self.process_sleep_data(db, user_id, start, end)
            step.record(self._save(db, user_id, [item["night"] for item in nights if item], device_model=model))
        client = CorosClient(db, user_id, self.oauth)
        for task, tool in (
            ("daily_activity", "queryDailyHealthData"),
            ("hrv", "querySleepHrv"),
            ("heart_rate", "queryHeartRateTimeSeries"),
        ):
            with run.step(task, commit=True) as step:
                samples = []
                for row in client.records(tool, start, end):
                    if task == "heart_rate":
                        readings = row.get("samples", [row])
                        if isinstance(readings, list):
                            for reading in readings:
                                if not isinstance(reading, dict):
                                    continue
                                point = {"timezone": row.get("timezone"), **reading}
                                if sample := mapping.heart_rate(point, user_id, model):
                                    samples.append(sample)
                    else:
                        samples.extend(mapping.daily(mcp_parse.daily_fields(row), user_id, model))
                reconcile_samples(db, user_id, samples)
                step.record(timeseries_service.bulk_create_samples(db, samples) if samples else 0)
        run.log_summary()
        return run.result
