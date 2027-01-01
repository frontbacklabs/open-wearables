from datetime import timedelta
from enum import StrEnum

# Oura and Garmin draw the line here, and Apple stages sleep from here on.
NAP_MAX_SLEEP = timedelta(hours=3)


class SleepStageType(StrEnum):
    IN_BED = "in_bed"
    AWAKE = "awake"
    SLEEPING = "sleeping"
    LIGHT = "light"
    DEEP = "deep"
    REM = "rem"
    UNKNOWN = "unknown"


ASLEEP_STAGES = frozenset({SleepStageType.SLEEPING, SleepStageType.LIGHT, SleepStageType.DEEP, SleepStageType.REM})
