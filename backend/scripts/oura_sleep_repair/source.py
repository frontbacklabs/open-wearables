"""Strict acquisition and whole-night construction without OAuth refresh or raw storage."""

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import cast
from uuid import UUID

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.config import settings
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.sleep_nights import SleepSession, group_nights, session_ids
from app.services.providers.oura.strategy import OuraStrategy
from app.utils.conversion import sleep_seconds_to_minutes
from app.utils.dates import offset_of
from scripts.oura_sleep_repair import Item, SkipError, require, unique_fields

Window = tuple[datetime, datetime]
Nights = tuple[list[list[SleepSession]], dict[UUID, Item]]


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: str = Field(min_length=1, max_length=255)
    connection_id: UUID
    source_id: UUID
    days: list[date] = Field(min_length=1, max_length=7)

    def check(self) -> None:
        require(self.user_id.strip() and self.user_id != "*", "invalid_scope")
        require(len(self.days) == len(set(self.days)), "invalid_scope")
        require(max(self.days) - min(self.days) < timedelta(days=7), "invalid_scope")
        require(max(self.days) < datetime.now(UTC).date() - timedelta(days=2), "recent_day")

    @property
    def start(self) -> datetime:
        return datetime.combine(min(self.days) - timedelta(days=2), datetime.min.time(), UTC)

    @property
    def end(self) -> datetime:
        return datetime.combine(max(self.days) + timedelta(days=2), datetime.max.time(), UTC)


class Selection(Target):
    event_id: UUID


class Scope(Target):
    windows: list[tuple[AwareDatetime, AwareDatetime]] = Field(min_length=1, max_length=16)
    sessions: list[str] = Field(min_length=1, max_length=16)

    def check(self) -> None:
        super().check()
        require(all(x.strip() and len(x) <= 100 for x in self.sessions), "invalid_scope")
        for values in (self.windows, self.sessions):
            require(len(values) == len(set(values)), "invalid_scope")
        for start, end in self.windows:
            require(self.start < start < end < self.end and end - start <= timedelta(days=2), "invalid_window")


def _get(client: httpx.Client, path: str, params: dict[str, str]) -> Item:
    with client.stream("GET", path, params=params) as response:
        require(response.status_code not in (401, 403), "access_rejected")
        require(response.status_code == 200 and "content-range" not in response.headers, "partial_fetch")
        body = bytearray()
        for chunk in response.iter_bytes():
            body.extend(chunk)
            require(len(body) <= 4_000_000, "oversize_page")
        page = json.loads(body, object_pairs_hook=unique_fields)
        require(isinstance(page, dict), "invalid_page")
        return page


def fetch(scope: Target, token: str, provider_user: str) -> list[Item]:
    """The sync paginator stores payloads and can refresh tokens. Use only these two GETs."""
    params = {"start_date": scope.start.date().isoformat(), "end_date": scope.end.strftime("%Y-%m-%dT23:59:59")}
    items: list[Item] = []
    seen: set[str] = set()
    try:
        with httpx.Client(
            base_url=OuraStrategy().api_base_url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
            trust_env=False,
            follow_redirects=False,
        ) as client:
            identity = _get(client, "/v2/usercollection/personal_info", {})
            require(identity.get("id") == provider_user, "wrong_account")
            for _ in range(16):
                page = _get(client, "/v2/usercollection/sleep", params)
                rows = page.get("data", False)
                require(isinstance(rows, list) and set(page) == {"data", "next_token"}, "incomplete_page")
                require(len(items) + len(rows) <= 256, "oversize_window")
                for row in rows:
                    require(isinstance(row, dict), "invalid_session")
                    items.append({k: v for k, v in row.items() if k not in ("heart_rate", "hrv")})
                cursor = page["next_token"]
                if cursor is None:
                    return items
                require(rows and isinstance(cursor, str) and cursor.strip() and cursor not in seen, "partial_fetch")
                seen.add(cursor)
                params["next_token"] = cursor
    except (httpx.HTTPError, ValueError) as error:
        raise SkipError("partial_fetch") from error
    raise SkipError("page_limit")


def _validate(item: Item, scope: Target) -> tuple[Window, str | None]:
    """Only expected non-sleeps and day mismatches may be set aside after checking membership."""
    require(item["type"] in {"long_sleep", "sleep", "late_nap", "rest", "deleted"}, "ambiguous_session")
    require(isinstance(item["id"], str) and item["id"].strip() and len(item["id"]) <= 100, "invalid_session")
    start, end = datetime.fromisoformat(item["bedtime_start"]), datetime.fromisoformat(item["bedtime_end"])
    day = date.fromisoformat(item["day"])
    require(start.tzinfo and end.tzinfo and start < end, "ambiguous_time")
    require(end - start <= timedelta(days=1), "invalid_duration")
    if item["type"] in {"rest", "deleted"}:
        return (start, end), "ambiguous_session"
    if day != end.date():
        return (start, end), "ambiguous_time"
    require(scope.start.date() <= day <= scope.end.date(), "unexpected_day")
    if isinstance(scope, Scope) and item["id"] in scope.sessions:
        _validate_selected(item, scope, day, start, end)
    return (start, end), None


def _validate_selected(item: Item, scope: Scope, day: date, start: datetime, end: datetime) -> None:
    require(day in scope.days and not item.get("low_battery_alert"), "incomplete_session")
    duration = (end - start).total_seconds()
    require(0 < duration <= 86400 and item["time_in_bed"] == duration, "invalid_duration")
    for key in (
        "time_in_bed",
        "total_sleep_duration",
        "awake_time",
        "deep_sleep_duration",
        "light_sleep_duration",
        "rem_sleep_duration",
        "latency",
        "efficiency",
    ):
        require(type(item[key]) is int and 0 <= item[key] <= duration, "incomplete_totals")
    require(item["efficiency"] <= 100 and item["total_sleep_duration"] > 0, "invalid_totals")
    classified = sum(item[k] for k in ("deep_sleep_duration", "light_sleep_duration", "rem_sleep_duration"))
    require(
        classified == item["total_sleep_duration"] and item["total_sleep_duration"] + item["awake_time"] == duration,
        "invalid_totals",
    )
    phases, epoch = (
        (item["sleep_phase_30_sec"], 30) if item.get("sleep_phase_30_sec") else (item["sleep_phase_5_min"], 300)
    )
    require(
        isinstance(phases, str) and set(phases) <= set("1234") and len(phases) * epoch == duration, "incomplete_stages"
    )


def _session(item: Item) -> SleepSession:
    """Adapt validated normalize_sleeps output without entering save_sleep_data."""
    start = datetime.fromisoformat(item["start_time"])
    record = EventRecordCreate(
        id=item["id"],
        user_id=item["user_id"],
        source="oura",
        source_name="Oura",
        device_model=None,
        external_id=item["oura_sleep_id"],
        category=EventCategory.SLEEP,
        type="sleep_session",
        start_datetime=start,
        end_datetime=datetime.fromisoformat(item["end_time"]),
        duration_seconds=item["duration_seconds"],
        zone_offset=offset_of(start),
    )
    stages = item["stages"]
    detail = EventRecordDetailCreate(
        record_id=record.id,
        is_nap=item["is_nap"],
        sleep_stages=item["stage_timestamps"],
        sleep_total_duration_minutes=sleep_seconds_to_minutes(item["total_sleep_duration"]),
        sleep_time_in_bed_minutes=sleep_seconds_to_minutes(item["duration_seconds"]),
        sleep_latency_seconds=item["sleep_latency_seconds"],
        sleep_efficiency_score=Decimal(str(item["efficiency_percent"]))
        if item["efficiency_percent"] is not None
        else None,
        sleep_deep_minutes=sleep_seconds_to_minutes(stages["deep_seconds"]),
        sleep_light_minutes=sleep_seconds_to_minutes(stages["light_seconds"]),
        sleep_rem_minutes=sleep_seconds_to_minutes(stages["rem_seconds"]),
        sleep_awake_minutes=sleep_seconds_to_minutes(stages["awake_seconds"]),
    )
    return record, detail


def provider() -> Oura247Data:
    return cast(Oura247Data, OuraStrategy().data_247)


def _screen_padding(scope: Target, items: list[Item], windows: list[Window], keys: set[str]) -> list[Item]:
    # Walk the same connected intervals as group_nights, including the stored
    # windows even if Oura returned no replacement. An invalid row can bridge
    # two other sessions, so check the whole component before filtering.
    spans: list[tuple[Window, bool, str | None]] = [(w, True, None) for w in windows]
    seen = set()
    sleeps = []
    for item in items:
        interval, reason = _validate(item, scope)
        key = item["id"]
        require(key not in seen, "duplicate_session")
        seen.add(key)
        spans.append((interval, key in keys, reason))
        if reason is None:
            sleeps.append(item)

    gap = timedelta(minutes=settings.sleep_end_gap_minutes)
    latest = None
    relevant = False
    problem = None
    for (start, end), selected, reason in sorted(spans, key=lambda span: span[0]):
        if latest is None or start - latest > gap:
            latest, relevant, problem = end, False, None
        latest = max(latest, end)
        relevant = relevant or selected
        problem = problem or reason
        if relevant and problem:
            raise SkipError(problem)
    if isinstance(scope, Scope):
        require(seen.issuperset(scope.sessions), "missing_session")
    return sleeps


def surrounding_nights(scope: Target, items: list[Item], windows: list[Window], keys: set[str]) -> Nights:
    try:
        require(0 <= settings.sleep_end_gap_minutes <= 1440, "unsupported_gap")
        sleeps = _screen_padding(scope, items, windows, keys)
        normalized = provider().normalize_sleeps(sleeps, scope.user_id)
        require(len(normalized) == len(sleeps), "incomplete_source")
        groups = group_nights([_session(item) for item in normalized], settings.sleep_end_gap_minutes)
        return groups, {item["id"]: item for item in normalized}
    except (KeyError, ValueError, TypeError, OverflowError) as error:
        raise SkipError("incomplete_source") from error


def whole_nights(scope: Scope, items: list[Item]) -> Nights:
    chosen = []
    groups, by_id = surrounding_nights(scope, items, scope.windows, set(scope.sessions))
    for group in groups:
        members = set(session_ids(group))
        if members.intersection(scope.sessions):
            require(members.issubset(scope.sessions), "unlisted_session")
            require(all(detail.is_nap is False for _, detail in group), "nap")
            chosen.append(group)
    return chosen, by_id
