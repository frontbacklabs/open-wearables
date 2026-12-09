"""Throne coverage declaration - the only data ingested is session-list scores and flags."""

from app.constants.series_types.throne import THRONE_SERIES
from app.schemas.enums import SeriesType

TIMESERIES: frozenset[SeriesType] = THRONE_SERIES
WORKOUT_FIELDS: frozenset[str] = frozenset()
SLEEP_FIELDS: frozenset[str] = frozenset()
