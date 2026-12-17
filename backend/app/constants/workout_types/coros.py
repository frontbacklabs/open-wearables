from functools import lru_cache

from app.schemas.enums import WorkoutType
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

# Tool guide workout codes. Activity records can also use device-specific codes.
SPORTS = {
    1: WorkoutType.RUNNING,
    2: WorkoutType.CYCLING,
    3: WorkoutType.SWIMMING,
    4: WorkoutType.STRENGTH_TRAINING,
    5: WorkoutType.TRAIL_RUNNING,
    100: WorkoutType.RUNNING,
    101: WorkoutType.RUNNING,
    102: WorkoutType.TRAIL_RUNNING,
    200: WorkoutType.CYCLING,
    201: WorkoutType.INDOOR_CYCLING,
    300: WorkoutType.POOL_SWIMMING,
    301: WorkoutType.OPEN_WATER_SWIMMING,
}


@lru_cache(maxsize=256)
def get_unified_workout_type(code: int) -> WorkoutType:
    if code not in SPORTS:
        logger.info("Unmapped COROS sport", provider="coros", task="workouts")
    return SPORTS.get(code, WorkoutType.OTHER)
