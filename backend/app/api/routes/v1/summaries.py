from datetime import date, timedelta
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from app.database import DbSession
from app.schemas.enums import ProviderName, TimelineBucket, TimelineGroupBy
from app.schemas.responses.activity import (
    ActivitySummary,
    ActivityTotals,
    BodySummary,
    RecoverySummary,
    SleepSummary,
)
from app.schemas.responses.activity.summaries import AppleDeviceTotalsResponse, SignalGapsResponse
from app.schemas.responses.dashboard import UserDataSummaryResponse, UserDataTimelineResponse
from app.schemas.utils import PaginatedResponse
from app.services import ApiKeyDep, system_info_service
from app.services.apple_device_totals_service import apple_device_totals
from app.services.signal_gaps_service import signal_gaps
from app.services.summaries_service import summaries_service
from app.utils.dates import DateTimeQueryParam, parse_query_datetime, parse_query_end_datetime
from app.utils.pagination import DEFAULT_PAGE_SIZE, PageLimitQueryParam

router = APIRouter()


@router.get("/users/{user_id}/summaries/activity")
def get_activity_summary(
    user_id: str,
    start_date: DateTimeQueryParam,
    end_date: DateTimeQueryParam,
    db: DbSession,
    _api_key: ApiKeyDep,
    cursor: str | None = None,
    limit: PageLimitQueryParam = DEFAULT_PAGE_SIZE,
    sort_order: Annotated[str, Query(pattern="^(asc|desc)$")] = "asc",
) -> PaginatedResponse[ActivitySummary]:
    """Returns daily aggregated activity metrics.

    Each day reports its highest-priority source; metrics it lacks are filled from lower-priority sources.

    Aggregates time-series data (steps, energy, heart rate, etc.) by day.
    """
    start_datetime = parse_query_datetime(start_date)
    end_datetime = parse_query_end_datetime(end_date)
    return summaries_service.get_activity_summaries(
        db, user_id, start_datetime, end_datetime, cursor, limit, sort_order
    )


@router.get("/users/{user_id}/summaries/activity/totals")
def get_activity_totals(
    user_id: str,
    start_date: DateTimeQueryParam,
    end_date: DateTimeQueryParam,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> ActivityTotals:
    """Returns the period's daily activity added up: days, steps, distance and active energy.

    The same days the daily summaries return, one per date after source priority,
    so a total matches what paging through them would add up to.
    """
    return summaries_service.get_activity_totals(
        db, user_id, parse_query_datetime(start_date), parse_query_end_datetime(end_date)
    )


@router.get("/users/{user_id}/summaries/sleep")
def get_sleep_summary(
    user_id: str,
    start_date: DateTimeQueryParam,
    end_date: DateTimeQueryParam,
    db: DbSession,
    _api_key: ApiKeyDep,
    cursor: str | None = None,
    limit: PageLimitQueryParam = DEFAULT_PAGE_SIZE,
    sort_order: Annotated[str, Query(pattern="^(asc|desc)$")] = "asc",
) -> PaginatedResponse[SleepSummary]:
    """Returns daily sleep metrics."""
    start_datetime = parse_query_datetime(start_date)
    end_datetime = parse_query_end_datetime(end_date)
    return summaries_service.get_sleep_summaries(db, user_id, start_datetime, end_datetime, cursor, limit, sort_order)


@router.get("/users/{user_id}/summaries/recovery")
def get_recovery_summary(
    user_id: str,
    start_date: DateTimeQueryParam,
    end_date: DateTimeQueryParam,
    db: DbSession,
    _api_key: ApiKeyDep,
    cursor: str | None = None,
    limit: PageLimitQueryParam = DEFAULT_PAGE_SIZE,
    sort_order: Annotated[str, Query(pattern="^(asc|desc)$")] = "asc",
) -> PaginatedResponse[RecoverySummary]:
    """Returns daily recovery metrics (resting HR, HRV, SpO2, main sleep, recovery score).

    One row per day from the highest-priority source, for every provider that supplies the
    underlying data. The recovery score is set only where a recovery-score record exists.
    """
    start_datetime = parse_query_datetime(start_date)
    end_datetime = parse_query_end_datetime(end_date)
    return summaries_service.get_recovery_summaries(
        db, user_id, start_datetime, end_datetime, cursor, limit, sort_order
    )


@router.get("/users/{user_id}/summaries/body")
def get_body_summary(
    user_id: str,
    db: DbSession,
    _api_key: ApiKeyDep,
    average_period: Annotated[int, Query(ge=1, le=7, description="Days to average vitals (1-7)")] = 7,
    latest_window_hours: Annotated[
        int, Query(ge=1, le=24, description="Hours for latest readings to be considered valid (1-24)")
    ] = 4,
) -> BodySummary | None:
    """Returns comprehensive body metrics with semantic grouping.

    Response is organized into three categories:
    - **static**: Slow-changing values (weight, height, body fat, muscle mass, BMI, age)
      Returns the most recent recorded value for each field.
    - **averaged**: Vitals averaged over a period (resting HR, HRV)
      Period is configurable via `average_period` parameter (1-7 days).
    - **latest**: Point-in-time readings (body temperature, blood pressure)
      Only returned if measured within `latest_window_hours` (default 4 hours).

    Returns null if no body data exists for the user.
    """
    return summaries_service.get_body_summary(db, user_id, average_period, latest_window_hours)


@router.get("/users/{user_id}/summaries/data")
def get_data_summary(
    user_id: str,
    db: DbSession,
    _api_key: ApiKeyDep,
    start_date: DateTimeQueryParam | None = None,
    end_date: DateTimeQueryParam | None = None,
) -> UserDataSummaryResponse:
    """Returns per-user data counts grouped by series type, event type, and provider.

    Optionally scope the counts to a date window via `start_date` / `end_date` (data points are
    filtered by `recorded_at`, events by their start time). Omitting both returns all-time counts.
    """
    start_datetime = parse_query_datetime(start_date) if start_date is not None else None
    end_datetime = parse_query_end_datetime(end_date) if end_date is not None else None
    return system_info_service.get_user_data_summary(db, user_id, start_datetime, end_datetime)


@router.get("/users/{user_id}/summaries/data/timeline")
def get_data_timeline(
    user_id: str,
    db: DbSession,
    _api_key: ApiKeyDep,
    start_date: DateTimeQueryParam | None = None,
    end_date: DateTimeQueryParam | None = None,
    bucket: Annotated[TimelineBucket, Query(description="Bucket width.")] = TimelineBucket.DAY,
    group_by: Annotated[TimelineGroupBy, Query(description="What each series counts.")] = TimelineGroupBy.PROVIDER,
    provider: ProviderName | None = None,
) -> UserDataTimelineResponse:
    """Returns when a user has data, as counts per time bucket.

    Buckets are truncated in UTC and only non-empty ones are returned, so the response is
    sparse: the caller fills the gaps for the window it asked for. Counts cover both the
    live and the archive table, so archived history does not read as missing data.

    Optionally scope to a window via `start_date` / `end_date` (by `recorded_at`); omitting
    both returns the user's whole history.
    """
    start_datetime = parse_query_datetime(start_date) if start_date is not None else None
    end_datetime = parse_query_end_datetime(end_date) if end_date is not None else None
    return system_info_service.get_user_data_timeline(
        db, user_id, bucket, group_by, start_datetime, end_datetime, provider
    )


def _validate_report_dates(start: date, end: date) -> None:
    if not 0 <= (end - start).days < 31:
        raise HTTPException(422, "Choose 1 to 31 consecutive local dates, inclusive.")
    if start <= date.min + timedelta(days=8) or end >= date.max - timedelta(days=9):
        raise HTTPException(422, "Dates must allow for adjacent readings and UTC offsets.")


@router.get("/users/{user_id}/summaries/signal-gaps")
def get_signal_gaps(
    user_id: str,
    start_date: Annotated[date, Query(description="First local date, inclusive")],
    end_date: Annotated[date, Query(description="Last local date, inclusive (31 days maximum)")],
    db: DbSession,
    _api_key: ApiKeyDep,
    min_gap_minutes: Annotated[int, Query(ge=30, le=1440, description="Minimum full silence to list")] = 120,
) -> SignalGapsResponse:
    """Report heart rate and MET silence per source. All timestamps are UTC.

    Gaps include nights and repeat across dates. The longest duration counts only the overlap with
    08:00–22:00 local, independent of the listing threshold. Its endpoints describe the full silence.
    A day needs a reading in the preceding seven days and settles at a reading at or beyond 22:00
    or 24 hours after the next midnight. Pending days list only closed gaps.
    """
    _validate_report_dates(start_date, end_date)
    return signal_gaps(db, user_id, start_date, end_date, min_gap_minutes)


@router.get("/users/{user_id}/summaries/apple-device-totals")
def get_apple_device_totals(
    user_id: str,
    start_date: Annotated[date, Query(description="First local date, inclusive")],
    end_date: Annotated[date, Query(description="Last local date, inclusive (31 days maximum)")],
    db: DbSession,
    _api_key: ApiKeyDep,
) -> AppleDeviceTotalsResponse:
    """Sum Apple-written steps and walking/running distance samples per local date and device source.

    Overlapping samples count as stored. Missing offsets require same-day Oura evidence.
    A missing or potentially incomplete series returns null. Dates with neither total are omitted.
    """
    _validate_report_dates(start_date, end_date)
    return apple_device_totals(db, user_id, start_date, end_date)
