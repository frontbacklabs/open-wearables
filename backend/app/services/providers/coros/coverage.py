from app.schemas.enums import HealthScoreCategory, SeriesType

SERIES = {
    "heart_rate": SeriesType.heart_rate,
    # Provisional Oura convention pending confirmation of the vendor's HRV method.
    "hrv": SeriesType.heart_rate_variability_rmssd,
    "steps": SeriesType.steps,
    "activeCalories": SeriesType.active_energy,
    "totalCalories": SeriesType.total_energy,
    "resting_heart_rate": SeriesType.resting_heart_rate,
}
TIMESERIES = frozenset(SERIES.values())
WORKOUT_FIELDS: frozenset[str] = frozenset({"distance", "energy_burned", "heart_rate_avg", "heart_rate_max"})
SLEEP_FIELDS = frozenset(
    {
        "sleep_total_duration_minutes",
        "sleep_time_in_bed_minutes",
        "sleep_deep_minutes",
        "sleep_rem_minutes",
        "sleep_light_minutes",
        "sleep_awake_minutes",
        "is_nap",
        "sleep_stages",
    }
)
HEALTH_SCORES = frozenset({HealthScoreCategory.SLEEP})
