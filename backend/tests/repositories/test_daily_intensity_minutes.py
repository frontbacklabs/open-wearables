from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import Date, Interval, asc, case, cast, event, func, literal_column
from sqlalchemy.orm import Session

from app.models import DataSource, SeriesSample
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.enums import SeriesType, get_series_type_id
from app.schemas.responses.activity import IntensityMinutesResult
from tests.factories import DataPointSeriesFactory, DataSourceFactory, UserFactory

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
ZONES = (100, 126, 152, 186)


def test_statement_count_and_bounds(db: Session) -> None:
    bounds: list[list[datetime]] = []

    def capture(conn: Any, cursor: Any, statement: str, parameters: dict[str, Any], *args: Any) -> None:
        if "series_sample" in statement:
            bounds.append(sorted(value for value in parameters.values() if isinstance(value, datetime)))

    connection = db.connection()
    event.listen(connection, "before_cursor_execute", capture)
    try:
        DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(
            db, "empty-user", START, START + timedelta(days=31), *ZONES
        )
    finally:
        event.remove(connection, "before_cursor_execute", capture)

    assert len(bounds) == 8
    for index, params in enumerate(bounds):
        start = START + timedelta(days=index * 4)
        end = START + timedelta(days=min(index * 4 + 4, 31))
        # Two local-date bounds plus the widened recorded_at bounds.
        assert params == [start - timedelta(days=1), start, end, end + timedelta(days=1)]


def _single_statement(
    db_session: Session,
    user_id: str,
    start_date: datetime,
    end_date: datetime,
    light_min: int,
    light_max: int,
    moderate_max: int,
    vigorous_max: int,
) -> list[IntensityMinutesResult]:
    """Pre-slicing query from main, kept independent as a parity reference."""
    hr_id = get_series_type_id(SeriesType.heart_rate)

    local_date = cast(
        SeriesSample.recorded_at + cast(func.coalesce(SeriesSample.zone_offset, "+00:00"), Interval),
        Date,
    )

    # Create minute bucket expression
    minute_trunc = func.date_trunc(literal_column("'minute'"), SeriesSample.recorded_at)

    # Subquery: bucket HR data by minute and get avg HR per minute
    minute_bucket = (
        db_session.query(
            local_date.label("activity_date"),
            DataSource.source,
            DataSource.device_model,
            minute_trunc.label("minute_bucket"),
            func.avg(SeriesSample.value).label("avg_hr_in_minute"),
        )
        .join(DataSource, SeriesSample.data_source_id == DataSource.id)
        .filter(
            DataSource.user_id == user_id,
            SeriesSample.recorded_at >= start_date - timedelta(days=1),
            SeriesSample.recorded_at < end_date + timedelta(days=1),
            local_date >= cast(start_date, Date),
            local_date < cast(end_date, Date),
            SeriesSample.series_type_definition_id == hr_id,
        )
        .group_by(
            local_date,
            DataSource.source,
            DataSource.device_model,
            minute_trunc,
        )
        .subquery()
    )

    # Main query: categorize minute buckets into intensity zones
    results = (
        db_session.query(
            minute_bucket.c.activity_date,
            minute_bucket.c.source,
            minute_bucket.c.device_model,
            # Light: 50-63% of max HR
            func.sum(
                case(
                    (
                        (minute_bucket.c.avg_hr_in_minute >= light_min)
                        & (minute_bucket.c.avg_hr_in_minute <= light_max),
                        1,
                    ),
                    else_=0,
                )
            ).label("light_minutes"),
            # Moderate: 64-76% of max HR
            func.sum(
                case(
                    (
                        (minute_bucket.c.avg_hr_in_minute > light_max)
                        & (minute_bucket.c.avg_hr_in_minute <= moderate_max),
                        1,
                    ),
                    else_=0,
                )
            ).label("moderate_minutes"),
            # Vigorous: 77-93% of max HR
            func.sum(
                case(
                    (
                        (minute_bucket.c.avg_hr_in_minute > moderate_max)
                        & (minute_bucket.c.avg_hr_in_minute <= vigorous_max),
                        1,
                    ),
                    else_=0,
                )
            ).label("vigorous_minutes"),
        )
        .group_by(
            minute_bucket.c.activity_date,
            minute_bucket.c.source,
            minute_bucket.c.device_model,
        )
        .order_by(asc(minute_bucket.c.activity_date))
        .all()
    )

    aggregates: list[IntensityMinutesResult] = []
    for row in results:
        aggregates.append(
            {
                "activity_date": row.activity_date,
                "source": row.source,
                "device_model": row.device_model,
                "light_minutes": int(row.light_minutes) if row.light_minutes else 0,
                "moderate_minutes": int(row.moderate_minutes) if row.moderate_minutes else 0,
                "vigorous_minutes": int(row.vigorous_minutes) if row.vigorous_minutes else 0,
            }
        )
    return aggregates


def test_month_matches_single_statement(db: Session) -> None:
    user = UserFactory()
    sources = [DataSourceFactory(user=user, device_model=model) for model in ("Watch", "Band")]
    for day in (0, 1, 3, 4, 15, 16, 23, 29, 30):
        for minute, average in enumerate((99, 100, 126, 127, 152, 153, 186, 187)):
            for delta in (-1, 0, 1):
                DataPointSeriesFactory(
                    data_source=sources[day % 2],
                    recorded_at=START + timedelta(days=day, minutes=minute, seconds=10 + delta),
                    value=average + delta,
                )

    end = START + timedelta(days=31)
    expected = _single_statement(db, user.id, START, end, *ZONES)
    actual = DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(db, user.id, START, end, *ZONES)
    assert len(expected) == 9
    assert actual == expected


@pytest.mark.parametrize(("zone", "minutes"), [("+14:00", 840), ("-12:00", -720), ("+05:30", 330), (None, 0)])
def test_local_midnight_at_slice_boundary(db: Session, zone: str | None, minutes: int) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    midnight = START + timedelta(days=4)
    for second, value in [(-1, 100), (0, 153)]:
        DataPointSeriesFactory(
            data_source=source,
            recorded_at=midnight + timedelta(seconds=second, minutes=-minutes),
            zone_offset=zone,
            value=value,
        )

    rows = DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(
        db, user.id, START, START + timedelta(days=5), *ZONES
    )
    assert [(r["activity_date"], r["light_minutes"], r["moderate_minutes"], r["vigorous_minutes"]) for r in rows] == [
        ((midnight - timedelta(days=1)).date(), 1, 0, 0),
        (midnight.date(), 0, 0, 1),
    ]


@pytest.mark.parametrize("days", [-1, 0, 1, 4, 5])
def test_range_lengths(db: Session, days: int) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    for day in range(6):
        DataPointSeriesFactory(data_source=source, recorded_at=START + timedelta(days=day), value=120)
    rows = DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(
        db, user.id, START, START + timedelta(days=days), *ZONES
    )
    assert [row["activity_date"] for row in rows] == [(START + timedelta(days=i)).date() for i in range(days)]


def test_non_midnight_bounds_match_single_statement(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user)
    start = START + timedelta(hours=18)
    end = START + timedelta(days=5, hours=9)
    # Both +14 samples fall at local midnight. Only the first is outside
    # the original recorded_at guard, even though both pass the date cast.
    for day in (0, 4):
        DataPointSeriesFactory(
            data_source=source, recorded_at=START + timedelta(days=day, hours=-14), zone_offset="+14:00", value=120
        )
    for day in (0, 5):
        DataPointSeriesFactory(data_source=source, recorded_at=START + timedelta(days=day), value=160)
    expected = _single_statement(db, user.id, start, end, *ZONES)
    assert [(r["activity_date"], r["light_minutes"]) for r in expected] == [
        (START.date(), 0),
        ((START + timedelta(days=4)).date(), 1),
    ]
    assert (
        DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(db, user.id, start, end, *ZONES) == expected
    )


def test_slice_midnight_follows_postgres_timezone(db: Session) -> None:
    db.connection().exec_driver_sql("SET LOCAL TIME ZONE 'America/Los_Angeles'")
    user = UserFactory()
    source = DataSourceFactory(user=user)
    # Jan 3 19:00 UTC + 14 hours casts to Jan 4 in Los Angeles. Cutting
    # at Jan 5 00:00 UTC would exclude it from both adjacent slices.
    DataPointSeriesFactory(
        data_source=source, recorded_at=START + timedelta(days=2, hours=19), zone_offset="+14:00", value=120
    )
    end = START + timedelta(days=5)
    expected = _single_statement(db, user.id, START, end, *ZONES)
    assert [r["activity_date"] for r in expected] == [(START + timedelta(days=3)).date()]
    actual = DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(db, user.id, START, end, *ZONES)
    assert actual == expected
