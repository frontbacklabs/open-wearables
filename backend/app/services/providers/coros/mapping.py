"""COROS records to Open Wearables. Timestamps without offsets use the account zone."""

from datetime import UTC, date, datetime, time
from decimal import Decimal
from math import isfinite
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.constants.sleep import SleepStageType
from app.constants.workout_types.coros import get_unified_workout_type
from app.schemas.enums import EventCategory
from app.schemas.enums.aggregation_method import daily_total_flag
from app.schemas.model_crud.activities import CalendarPeriod, EventRecordCreate, EventRecordDetailCreate, SleepStage
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.providers.coros import Activity
from app.services.providers.coros.coverage import SERIES
from app.services.providers.coros.devices import product_type
from app.utils.dates import offset_of

Row = dict[str, Any]


def zone(row: Row, fallback: ZoneInfo = ZoneInfo("UTC")) -> ZoneInfo:
    try:
        name = row.get("timezone") or row.get("timeZone")
        return ZoneInfo(name) if name else fallback
    except (ZoneInfoNotFoundError, ValueError, TypeError, OSError):
        return fallback


def number(value: Any, maximum: float = 1_000_000) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if isfinite(result) and 0 <= result <= maximum else None


def timestamp(value: Any, tz: ZoneInfo) -> datetime | None:
    try:
        if isinstance(value, str) and not value.isdecimal():
            if len(value) < 15:
                return None
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=tz)
        else:
            epoch = number(value, 4_102_444_800_000)
            if epoch is None:
                return None
            dt = datetime.fromtimestamp(epoch / 1000 if epoch >= 10**11 else epoch, UTC).astimezone(tz)
        return dt if 1970 <= dt.year <= 2100 else None
    except (ValueError, OverflowError, OSError):
        return None


def day(row: Row) -> date | None:
    try:
        result = date.fromisoformat(str(row.get("date") or row.get("wakeDate")))
        return result if 1970 <= result.year <= 2100 else None
    except ValueError:
        return None


def interval(row: Row, tz: ZoneInfo) -> tuple[datetime, datetime] | None:
    start = timestamp(row.get("startTimestamp") or row.get("startTime") or row.get("start"), tz)
    end = timestamp(row.get("endTimestamp") or row.get("endTime") or row.get("end"), tz)
    if start and end and start.astimezone(UTC) < end.astimezone(UTC):
        return start, end
    return None


def sessions(row: Row, wake: date) -> list[Row]:
    tz = zone(row)
    main = row.get("mainSleep", row)
    naps = row.get("naps")
    windows = [main, *(naps if isinstance(naps, list) else [])]
    result = []
    for index, item in enumerate(windows):
        if not isinstance(item, dict) or not (bounds := interval(item, tz)):
            continue
        start, end = bounds
        begin, finish = start.astimezone(UTC), end.astimezone(UTC)
        elapsed = (finish - begin).total_seconds() / 60
        if elapsed > 1440:
            continue
        nap = index > 0 or item.get("isNap") is True
        identity = f"nap:{begin.isoformat()}" if nap else f"main:{wake}"
        duration = number(item.get("asleepMinutes", item.get("durationMinutes")), elapsed)
        minutes = {}
        stages = []
        for source in (item, row) if item is not row else (item,):
            entries = source.get("stages")
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict) or not (times := interval(entry, zone(entry, tz))):
                    continue
                left, right = (dt.astimezone(UTC) for dt in times)
                label = str(entry.get("stage")).lower()
                if label in ("deep", "light", "rem", "awake") and begin <= left < right <= finish:
                    stages.append(SleepStage(stage=SleepStageType(label), start_time=left, end_time=right))
        stages.sort(key=lambda s: s.start_time)
        timeline: list[SleepStage] = []
        for stage in stages:
            if not timeline or stage.start_time >= timeline[-1].end_time:
                timeline.append(stage)
        for key in ("deep", "light", "rem", "awake"):
            if any(s.stage == key for s in timeline):
                continue
            count = number(item.get(key + "Minutes"), elapsed)
            ratio = number(item.get(key + "Ratio"), 100)
            if count is not None:
                minutes[key] = round(count)
            elif duration is not None and ratio is not None and key != "awake":
                minutes[key] = round(duration * ratio / 100)
        result.append(
            dict(
                external_id=f"coros:{identity}",
                start=start,
                end=end,
                nap=nap,
                asleep_minutes=round(duration) if duration is not None else None,
                minutes=minutes,
                stages=timeline,
            )
        )
    return result


def daily(row: Row, user_id: str, model: str | None = None) -> list[TimeSeriesSampleCreate]:
    if not (local_day := day(row)):
        return []
    midnight = datetime.combine(local_day, time.min, zone(row))
    offset = offset_of(midnight)
    samples = []
    for key, series in SERIES.items():
        value = number(row.get(key))
        if value is None or (key in ("heart_rate", "resting_heart_rate", "hrv") and not 0 < value <= 1000):
            continue
        samples.append(
            TimeSeriesSampleCreate(
                user_id=user_id,
                source="coros",
                device_model=model,
                series_type=series,
                recorded_at=midnight.astimezone(UTC),
                zone_offset=offset,
                value=value,
                period=CalendarPeriod.of_date(local_day, offset),
                is_daily_total=daily_total_flag(series, True),
            )
        )
    return samples


def heart_rate(row: Row, user_id: str, model: str | None = None) -> TimeSeriesSampleCreate | None:
    when = timestamp(row.get("timestamp") or row.get("time"), zone(row))
    bpm = number(row.get("heartRate", row.get("value")), 300)
    if not when or not bpm:
        return None
    return TimeSeriesSampleCreate(
        user_id=user_id,
        source="coros",
        device_model=model,
        series_type=SERIES["heart_rate"],
        recorded_at=when.astimezone(UTC),
        zone_offset=offset_of(when),
        value=bpm,
    )


def workout(row: Row, user_id: str) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
    activity = Activity.model_validate(row)
    bounds = interval(row, zone(row))
    if not bounds:
        raise ValueError("Missing activity interval")
    start, end = (dt.astimezone(UTC) for dt in bounds)
    elapsed = int((end - start).total_seconds())
    if not 0 < elapsed <= 2**31 - 1:
        raise ValueError("Invalid activity duration")
    duration = number(row.get("durationSeconds"), elapsed)
    model = row.get("_recording_model")
    device_type = product_type(model)
    record = EventRecordCreate(
        id=uuid4(),
        external_id=activity.label_id,
        user_id=user_id,
        source="coros",
        source_name="COROS",
        device_model=model if device_type else None,
        device_type=device_type,
        category=EventCategory.WORKOUT,
        type=get_unified_workout_type(activity.sport_type).value,
        start_datetime=start,
        end_datetime=end,
        zone_offset=offset_of(bounds[0]),
        duration_seconds=int(duration or elapsed),
    )
    distance = number(row.get("distanceMeters"), 10**7)
    km = number(row.get("distanceKm"), 10000)
    if distance is None and km is not None:
        distance = km * 1000
    kcal = number(row.get("calories"))
    avg = number(row.get("averageHeartRate", row.get("avgHeartRate")), 300)
    peak = number(row.get("maxHeartRate"), 300)
    return record, EventRecordDetailCreate(
        record_id=record.id,
        distance=Decimal(str(distance)) if distance is not None else None,
        energy_burned=Decimal(str(kcal)) if kcal is not None else None,
        heart_rate_avg=Decimal(str(avg)) if avg else None,
        heart_rate_max=int(peak) if peak else None,
    )
