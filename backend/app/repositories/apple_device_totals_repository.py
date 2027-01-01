from datetime import date, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from sqlalchemy import text

from app.database import DbSession
from app.repositories.local_day import OFFSET_REACH, utc_midnight
from app.schemas.enums import SeriesType, get_series_type_id

STEPS = get_series_type_id(SeriesType.steps)
DISTANCE = get_series_type_id(SeriesType.distance_walking_running)

# A sample with no place can invalidate several days. Keep the exclusion per series and source.
_TOTALS = text(f"""
    WITH placed AS (
        SELECT s.series_type_definition_id AS kind, s.value, s.recorded_at AT TIME ZONE 'UTC' AS instant,
               CASE WHEN s.zone_offset IS NOT NULL
                    THEN ((s.recorded_at AT TIME ZONE 'UTC') + s.zone_offset::interval)::date
                    ELSE fallback.day END AS day
        FROM series_sample s
        LEFT JOIN LATERAL (
            SELECT day FROM unnest(CAST(:starts AS timestamptz[]), CAST(:ends AS timestamptz[]), CAST(:days AS date[]))
                AS spans(lo, hi, day)
            WHERE s.zone_offset IS NULL AND s.recorded_at >= lo AND s.recorded_at < hi
            ORDER BY lo DESC LIMIT 1
        ) fallback ON true
        WHERE s.data_source_id = :source AND s.series_type_definition_id IN ({STEPS}, {DISTANCE})
          AND s.recorded_at >= :lo AND s.recorded_at < :hi AND s.recorded_at <= :now
    ), totals AS (
        SELECT day, kind, sum(value) AS total
        FROM placed WHERE day BETWEEN :start AND :end GROUP BY day, kind
    )
    SELECT day, sum(total) FILTER (WHERE kind = {STEPS}), sum(total) FILTER (WHERE kind = {DISTANCE})
    FROM totals t
    WHERE NOT EXISTS (
        SELECT 1 FROM placed p WHERE p.day IS NULL AND p.kind = t.kind
          AND t.day BETWEEN (p.instant - :reach)::date AND (p.instant + :reach)::date
    )
    GROUP BY day
""")


def device_totals(
    db: DbSession, source: UUID, start: date, end: date, now: datetime, spans: list[tuple[datetime, datetime, date]]
) -> list[tuple[date, Decimal | None, Decimal | None]]:
    rows = db.execute(
        _TOTALS,
        {
            "source": source,
            "start": start,
            "end": end,
            "now": now,
            "reach": OFFSET_REACH,
            "lo": utc_midnight(start) - OFFSET_REACH,
            "hi": utc_midnight(end + timedelta(days=1)) + OFFSET_REACH,
            "starts": [lo for lo, _, _ in spans],
            "ends": [hi for _, hi, _ in spans],
            "days": [day for _, _, day in spans],
        },
    )
    return [(day, steps, distance) for day, steps, distance in rows]
