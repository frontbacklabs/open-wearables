"""Keep provisional connector field names and unit assumptions here."""

from datetime import UTC, date
from typing import Any
from zoneinfo import ZoneInfo

from app.schemas.providers.eight_sleep import Interval, SleepSession
from app.services.providers.eight_sleep.coverage import SERIES
from app.services.providers.mcp_common.sleep import Night, Session, local, timezone
from app.utils.conversion import sleep_seconds_to_minutes


def account_zone(status: dict[str, Any]) -> ZoneInfo | None:
    return timezone(status.get("timezone"))


def days(zone: ZoneInfo | None, summaries: dict[str, Any], sessions: dict[str, Any]) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    for item in summaries.get("days") or []:
        if item and item.get("date"):
            rows[item["date"]] = {"summary": item, "sessions": [], "zone": zone, "day": item["date"]}
    for raw in sessions.get("sessions") or []:
        try:
            parsed = SleepSession.model_validate(raw)
            end = local(parsed.end, zone)
        except (ValueError, OverflowError):
            continue
        day = raw.get("date") or end.date().isoformat()
        row = rows.setdefault(day, {"summary": {}, "sessions": [], "zone": zone, "day": day})
        row["sessions"].append(raw)
    return list(rows.values())


def map_day(raw: dict[str, Any]) -> Night:
    summary = raw["summary"]
    zone = raw["zone"]
    night = Night(date.fromisoformat(raw["day"]), zone, score=summary.get("score"))
    night.averages = {
        series: summary[key] for key, series in SERIES.items() if isinstance(summary.get(key), (float, int))
    }
    for item in raw["sessions"]:
        try:
            parsed = SleepSession.model_validate(item)
            start = local(parsed.start, zone)
            end = local(parsed.end, zone).astimezone(UTC)
        except (ValueError, OverflowError):
            continue
        if start.astimezone(UTC) >= end:
            continue
        session = Session(str(parsed.session_id), start, end, parsed.is_nap, parsed.efficiency)
        if parsed.sleep_duration_seconds is not None:
            session.asleep_minutes = sleep_seconds_to_minutes(parsed.sleep_duration_seconds)
        elif parsed.stage_durations:
            asleep = [parsed.stage_durations.get(stage) for stage in ("deep", "light", "rem")]
            if None not in asleep:
                session.asleep_minutes = sleep_seconds_to_minutes(*asleep)
        for stage, seconds in (parsed.stage_durations or {}).items():
            if (minutes := sleep_seconds_to_minutes(seconds)) is not None:
                session.minutes[stage] = minutes
        for stage in item.get("stages") or []:
            try:
                interval = Interval.model_validate(stage)
                session.add_stage(
                    interval.stage,
                    local(interval.start, zone).astimezone(UTC),
                    local(interval.end, zone).astimezone(UTC),
                )
            except (ValueError, OverflowError):
                continue
        night.sessions.append(session)
    return night
