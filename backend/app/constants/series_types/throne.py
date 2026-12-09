"""Throne Personal API fields mapped to fork-reserved series types."""

from app.schemas.enums import SeriesType

THRONE_SCORE_SERIES: dict[str, SeriesType] = {
    "gut_health_score": SeriesType.throne_gut_health_score,
    "hydration_score": SeriesType.throne_hydration_score,
    "bathroom_habits_score": SeriesType.throne_bathroom_habits_score,
    "bristol_stool_scale": SeriesType.throne_bristol_stool_type,
}

THRONE_SERIES: frozenset[SeriesType] = frozenset(
    {
        *THRONE_SCORE_SERIES.values(),
        SeriesType.throne_bowel_movement,
        SeriesType.throne_urination,
    }
)
