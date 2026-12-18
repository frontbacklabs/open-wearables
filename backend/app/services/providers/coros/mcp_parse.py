"""Translate COROS MCP pages into records. The public examples omit some identifiers."""

import json
import re
from collections.abc import Iterator

from app.services.providers.coros.mapping import Row

DATE = r"\d{4}-\d{2}-\d{2}"
STAMP = rf"{DATE}[ T]\d{{2}}:\d{{2}}(?::\d{{2}})?(?:Z|[+-]\d{{2}}:\d{{2}})?"
LABELS = {
    "Sleep Score": "sleepScore",
    "Deep Sleep Ratio": "deepRatio",
    "REM Ratio": "remRatio",
    "Light Sleep Ratio": "lightRatio",
    "Awake Time": "awakeMinutes",
    "Average HRV": "hrv",
    "HRV": "hrv",
    "Steps": "steps",
    "Active Calories": "activeCalories",
    "Total Calories": "totalCalories",
    "Resting Heart Rate": "restingHeartRate",
    "Average Heart Rate": "averageHeartRate",
    "Max Heart Rate": "maxHeartRate",
    "Maximum Heart Rate": "maxHeartRate",
    "Calories": "calories",
    "sportType": "sportType",
    "startTimestamp": "startTimestamp",
    "endTimestamp": "endTimestamp",
}


def decode(content: list[Row]) -> Row:
    text = "\n".join(
        item["text"]
        for item in content
        if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str)
    )
    try:
        parsed = json.loads(text)
    except ValueError:
        return {"text": text}
    return parsed if isinstance(parsed, dict) else {"data": parsed}


def cursor(page: Row) -> str | None:
    token = page.get("nextCursor")
    if isinstance(token, str) and token:
        return token
    match = re.search(r"(?mi)^Next cursor:[ \t]*(\S+)", str(page.get("text", "")))
    return match[1] if match else None


def minute_samples(day: str, hour: str, slots: str) -> Iterator[Row]:
    for minute, slot in enumerate(re.split(r"[\s,|]+", slots.strip())[:60]):
        for reading in slot.split("/"):
            match = re.fullmatch(r"(\d+)(?:\+(\d{1,2})s?)?", reading)
            if match:
                second = int(match[2] or 0)
                yield {"timestamp": f"{day}T{hour}:{minute:02}:{second:02}", "heartRate": match[1]}


def text_rows(text: str) -> Iterator[Row]:
    row: Row = {}
    for line in text.splitlines():
        line = line.strip()
        sport = re.match(rf"\d+\. Sport\((\d+)\).*?({DATE})", line)
        if sport or re.fullmatch(DATE, line):
            if row:
                yield row
            row = {"sportType": sport[1], "date": sport[2]} if sport else {"date": line}
            continue
        hour = re.match(r"^(\d\d):00\s*[:|]?\s+(.+)", line)
        if hour and "date" in row:
            yield from minute_samples(row["date"], hour[1], hour[2])
            continue
        window = re.search(rf"({STAMP})\s+-\s+({STAMP})", line)
        if window:
            bounds = {"start": window[1], "end": window[2]}
            stage = re.search(r"\b(deep|light|rem|awake)\b", line, re.I)
            if stage:
                row.setdefault("stages", []).append({**bounds, "stage": stage[1]})
            elif line.startswith("Nap"):
                row.setdefault("naps", []).append(bounds)
            elif line.startswith("Main Sleep Window"):
                row.update(bounds)
            continue
        for field in line.split("|"):
            key, _, value = field.strip().partition(":")
            value = value.strip()
            if key == "labelId" and value:
                row[key] = value
            elif key == "Main Sleep (asleep)":
                duration = re.fullmatch(r"(?:(\d{1,3})h\s*)?(\d{1,4})\s*min", value)
                if duration:
                    row["asleepMinutes"] = int(duration[1] or 0) * 60 + int(duration[2])
            elif key in ("Workout Time", "Duration"):
                clock = re.fullmatch(r"(\d{1,4}):([0-5]\d):([0-5]\d)", value)
                if clock:
                    row["durationSeconds"] = int(clock[1]) * 3600 + int(clock[2]) * 60 + int(clock[3])
            elif key == "Distance":
                distance = re.fullmatch(r"([\d.]+)\s*(km|m)", value)
                if distance:
                    row["distanceKm" if distance[2] == "km" else "distanceMeters"] = distance[1]
            elif key in LABELS:
                metric = re.fullmatch(r"([\d.]+)\s*(?:%|min|bpm|ms|kcal)?", value)
                if metric:
                    row[LABELS[key]] = metric[1]
    if row:
        yield row


def rows(page: Row) -> Iterator[Row]:
    if isinstance(page.get("text"), str):
        yield from text_rows(page["text"])
        return
    data = page.get("data", page)
    tz = page.get("timezone") or page.get("timeZone")
    if isinstance(data, dict):
        tz = data.get("timezone") or data.get("timeZone") or tz
        for key in ("records", "activities", "days", "items", "summary", "samples"):
            if key == "samples" and ("date" in data or "wakeDate" in data):
                break
            if key in data:
                data = data[key]
                break
    for item in data if isinstance(data, list) else [data]:
        if isinstance(item, dict):
            yield {**item, "timezone": item.get("timezone") or item.get("timeZone") or tz}


def daily_fields(row: Row) -> Row:
    result = dict(row)
    for key in ("heartRate", "steps"):
        if isinstance(row.get(key), dict):
            result.update(row[key])
    result["heart_rate"] = result.get("averageHeartRate", result.get("avgHeartRate"))
    result["resting_heart_rate"] = result.get("restingHeartRate")
    result["hrv"] = result.get("averageHrv", result.get("avgHrv", result.get("hrv")))
    return result
