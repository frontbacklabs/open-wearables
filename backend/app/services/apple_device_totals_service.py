from datetime import UTC, date, datetime, timedelta
from itertools import pairwise

from app.constants.devices_map.device_types import is_apple_own_source
from app.database import DbSession
from app.repositories.apple_device_totals_repository import device_totals
from app.repositories.local_day import utc_midnight
from app.repositories.signal_gaps_repository import offset_readings, retention_cutoffs, shared_offsets, sources_for_user
from app.schemas.enums import ProviderName
from app.schemas.responses.activity.summaries import AppleDeviceDay, AppleDeviceTotalsResponse
from app.services.priority_service import priority_service
from app.services.signal_gaps_service import DAY, Offsets, source_metadata


def _oura_spans(readings: list[tuple[datetime, timedelta]]) -> list[tuple[datetime, datetime, date]]:
    """Clip each in-force interval to the local day with evidence for it."""
    by_day: dict[date, list[tuple[datetime, timedelta]]] = {}
    for at, delta in readings:
        by_day.setdefault((at + delta).date(), []).append((at, delta))
    spans = []
    for day, observations in by_day.items():
        offsets = Offsets(observations)
        midnight = utc_midnight(day)
        bounds = [midnight - offsets.deltas[0], *offsets.times[1:], midnight + DAY - offsets.deltas[-1]]
        for lo, hi in pairwise(bounds):
            delta = offsets.at(lo)
            spans.append((max(lo, midnight - delta), min(hi, midnight + DAY - delta), day))
    return spans


def apple_device_totals(
    db: DbSession, user_id: str, start: date, end: date, *, now: datetime | None = None
) -> AppleDeviceTotalsResponse:
    now = (now or datetime.now(UTC)).astimezone(UTC)
    sources = sources_for_user(db, user_id)
    devices = [s for s in sources if s.provider == ProviderName.APPLE and is_apple_own_source(s.source_app_id)]
    if not devices:
        return AppleDeviceTotalsResponse(data=[])
    cutoffs = retention_cutoffs(db, devices)
    # Include neighboring dates so a known out-of-range sample cannot invalidate a requested total.
    earliest, latest = start - 2 * DAY, end + 2 * DAY
    observations = {
        s.id: list(offset_readings(db, s.id, earliest, latest, now)) for s in sources if s.provider == ProviderName.OURA
    }
    spans = _oura_spans(shared_offsets(db, observations, earliest, latest, now))
    ranking = priority_service.get_source_ranking(db)
    rows = []
    for source in devices:
        for day, steps, distance in device_totals(db, source.id, max(start, cutoffs[source.id]), end, now, spans):
            rows.append(
                AppleDeviceDay(
                    date=day,
                    data_source_id=source.id,
                    source=source_metadata(source),
                    device_type=source.device_type,
                    steps=float(steps) if steps is not None else None,
                    distance_meters=float(distance) if distance is not None else None,
                )
            )
    return AppleDeviceTotalsResponse(
        data=sorted(rows, key=lambda r: (r.date, ranking.rank(r.source.provider, r.device_type), r.data_source_id))
    )
