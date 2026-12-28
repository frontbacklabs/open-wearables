import math
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, ValidationError
from sqlalchemy.inspection import inspect

from app.database import BaseDbModel
from app.utils.logging_setup import describe_error
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


def to_decimal(value: Any) -> Decimal | None:
    """Coerce a numeric value (often a string) to Decimal; None if not numeric."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None


def as_int(value: Any) -> int | None:
    """Coerce a value to int; None if missing or not convertible (e.g. NaN/Infinity)."""
    if value is None:
        return None
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return None


def as_float(value: Any) -> float | None:
    """Coerce a value to float; None if missing or not convertible. Zero is kept."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError, OverflowError):
        return None


def as_seconds(value: Any) -> float | None:
    """Coerce a duration to seconds, fraction kept; None if missing or not a finite number."""
    seconds = as_float(value)
    return seconds if seconds is not None and math.isfinite(seconds) else None


def as_model[ModelT: BaseModel](model: type[ModelT], value: Any) -> ModelT | None:
    """Validate a raw mapping (e.g. a json_binary column) into a model; None if empty or malformed."""
    if not value:
        return None
    try:
        return model.model_validate(value)
    except ValidationError as exc:
        logger.warning(
            "Discarding malformed payload",
            action="discard_malformed_payload",
            model=model.__name__,
            invalid_fields=[".".join(map(str, issue["loc"])) for issue in exc.errors()],
            error=describe_error(exc),
        )
        return None


def as_dict_list(value: Any) -> list[dict] | None:
    """Coerce a raw json_binary array (e.g. workout segments) to objects; None if empty or malformed."""
    if not isinstance(value, list):
        return None
    return [item for item in value if isinstance(item, dict)] or None


def minutes_to_seconds(minutes: int | None) -> int | None:
    return minutes * 60 if minutes is not None else None


def sum_optional[NumberT: (int, float)](*values: NumberT | None) -> NumberT | None:
    """Sum of the reported values; None when none of them is reported."""
    if all(v is None for v in values):
        return None
    return sum(v or 0 for v in values)


def seconds_to_minutes(*seconds: int | None) -> int | None:
    """Whole minutes in the summed durations; None when none of them is reported."""
    total = sum_optional(*seconds)
    return total // 60 if total is not None else None


def sleep_seconds_to_minutes(*seconds: float | None) -> int | None:
    """Summed sleep durations to the nearest whole minute; None when none of them is reported.

    Half a minute rounds up; round() would take 400.5 to the even 400. Pass seconds with their
    fraction: cutting each part first can lose the second that decides the minute.
    """
    reported = [value for value in seconds if value is not None]
    if not reported:
        return None
    # To the microsecond, or float noise can leave a sum of exactly half a minute just under it.
    total = round(sum(reported), 6)
    return int((total + 30) // 60)


_KCAL_PER_KJ = Decimal("0.239006")  # 1 kcal = 4.184 kJ


def kilojoules_to_kcal(kilojoules: Any) -> Decimal | None:
    """Convert kilojoules to kilocalories; None if not numeric."""
    kj = to_decimal(kilojoules)
    return kj * _KCAL_PER_KJ if kj is not None else None


def energy_difference(total: float | None, part: float | None) -> float | None:
    """The rest of a total energy once part of it is taken out; None when either is missing or part exceeds it."""
    if total is None or part is None or part > total:
        return None
    return total - part


def base_to_dict(instance: BaseDbModel) -> dict[str, str | None]:
    """Function to convert SQLALchemy Base model into dict."""
    b2d = {}
    for column in inspect(instance).mapper.column_attrs:
        value = getattr(instance, column.key)

        if isinstance(value, (datetime)):
            value = value.isoformat()

        b2d[column.key] = value

    return b2d
