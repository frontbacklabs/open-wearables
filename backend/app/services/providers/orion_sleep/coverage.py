from app.schemas.enums import HealthScoreCategory, SeriesType

SERIES = {
    "heart_rate": SeriesType.heart_rate,
    # Provisional Oura convention pending confirmation of the vendor's HRV method.
    "hrv": SeriesType.heart_rate_variability_rmssd,
    "breath_rate": SeriesType.respiratory_rate,
    "breathing_disturbances": SeriesType.sleeping_breathing_disturbances,
}
TIMESERIES = frozenset(SERIES.values())
WORKOUT_FIELDS: frozenset[str] = frozenset()
SLEEP_FIELDS = frozenset(
    {
        "sleep_total_duration_minutes",
        "sleep_time_in_bed_minutes",
        "sleep_efficiency_score",
        "sleep_deep_minutes",
        "sleep_rem_minutes",
        "sleep_light_minutes",
        "sleep_awake_minutes",
        "is_nap",
        "sleep_stages",
    }
)
HEALTH_SCORES = frozenset({HealthScoreCategory.SLEEP})
