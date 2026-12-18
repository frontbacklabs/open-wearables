"""Orion groups epoch arrays under each metric, indexed by session_id."""

from datetime import UTC, date, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from app.schemas.enums import SeriesType
from app.schemas.providers.orion_sleep import InsightSession
from app.services.providers.mcp_common.sleep import Night, Session, local, timezone
from app.services.providers.orion_sleep.coverage import SERIES


def account_zone(answer: dict[str, Any]) -> ZoneInfo | None:
    return timezone(answer.get("timezone"))


def days(answer: dict[str, Any]) -> list[dict[str, Any]]:
    granularities = answer.get("granularities") or {}
    data = (granularities.get("day") or {}).get("data") or {}
    return [dict(day=key, timezone=answer.get("timezone"), insight=value) for key, value in data.items() if value]


def _readings(metric: dict[str, Any], session_id: str) -> list[Any]:
    readings = (metric.get("sessions") or {}).get(session_id)
    if isinstance(readings, dict):
        readings = readings.get("readings")
    return readings if isinstance(readings, list) else []


def map_day(raw: dict[str, Any]) -> Night:
    day = raw["insight"]
    night = Night(date.fromisoformat(raw["day"]), timezone(raw.get("timezone")), score=day.get("score"))
    metrics = day.get("metrics") or {}
    duration = metrics.get("sleep_duration") or {}
    for entry in day.get("sessions") or []:
        try:
            parsed = InsightSession.model_validate(entry)
            start = local(parsed.start, night.zone)
            end = local(parsed.end, night.zone).astimezone(UTC)
        except (ValueError, OverflowError):
            continue
        origin = start.astimezone(UTC)
        if end <= origin:
            continue
        session = Session(str(parsed.session_id), start, end, parsed.is_nap, parsed.efficiency)
        night.sessions.append(session)
        interval = timedelta(seconds=parsed.epoch_seconds or 30)
        for i, label in enumerate(_readings(duration, session.external_id)):
            at = origin + i * interval
            if isinstance(label, str):
                session.add_stage(label, at, min(at + interval, end))
        for key, series in SERIES.items():
            readings = _readings(metrics.get(key) or {}, session.external_id)
            previous = False
            for i, value in enumerate(readings):
                at = origin + i * interval
                if at >= end:
                    break
                if series == SeriesType.sleeping_breathing_disturbances:
                    # Count runs only. The day-level value is a duration in seconds.
                    if value in (True, False):
                        if session.breathing_disturbance_onsets is None:
                            session.breathing_disturbance_onsets = 0
                        if value and not previous:
                            session.breathing_disturbance_onsets += 1
                        previous = bool(value)
                elif isinstance(value, (int, float)):
                    session.samples.append((at, series, value))
    # Day totals cannot be attributed to one session when naps are present.
    if len(night.sessions) == 1 and len(day["sessions"]) == 1:
        session = night.sessions[0]
        if isinstance(duration.get("value"), (float, int)):
            session.asleep_minutes = round(duration["value"])
        session.minutes = {
            k: round(duration[k])
            for k in ("awake", "light", "deep", "rem")
            if isinstance(duration.get(k), (int, float))
        }
    sampled = {series for session in night.sessions for _, series, _ in session.samples}
    for key, series in SERIES.items():
        value = (metrics.get(key) or {}).get("value")
        if series not in sampled and key != "breathing_disturbances" and isinstance(value, (int, float)):
            night.averages[series] = value
    return night
