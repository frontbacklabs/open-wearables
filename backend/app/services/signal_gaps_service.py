"""Source-local reporting from raw signals. A day is evaluated again on every read."""

from bisect import bisect_right
from datetime import UTC, date, datetime, timedelta
from typing import Literal, NamedTuple

from app.database import DbSession
from app.models import DataSource
from app.repositories import signal_gaps_repository as repo
from app.repositories.local_day import OFFSET_REACH, utc_midnight
from app.schemas.enums.device_type import DeviceType
from app.schemas.responses.activity.summaries import SignalGap, SignalGapDay, SignalGapsResponse
from app.schemas.utils import SourceMetadata

DAY = timedelta(days=1)
LOOKBACK = 7 * DAY


def source_metadata(source: DataSource) -> SourceMetadata:
    return SourceMetadata(
        provider=source.provider,
        source=source.source,
        device=source.device_model,
        device_type=DeviceType(source.device_type) if source.device_type in DeviceType else None,
        device_id=source.device_id,
    )


class Offsets:
    """Observed fixed offsets, effective from their timestamps until the next observation."""

    def __init__(self, readings: list[tuple[datetime, timedelta]]) -> None:
        by_time = dict(sorted(readings))
        self.times = list(by_time)
        self.deltas = list(by_time.values())

    def at(self, instant: datetime) -> timedelta:
        return self.deltas[max(0, bisect_right(self.times, instant) - 1)]

    def boundary(self, wall: datetime, *, last: bool = False) -> datetime:
        # 'wall' encodes clock digits only. Apply each possible offset and keep real occurrences.
        matches = [wall - delta for delta in set(self.deltas) if self.at(wall - delta) == delta]
        if matches:
            return max(matches) if last else min(matches)
        for i, change in enumerate(self.times[1:], 1):
            if change + self.deltas[i - 1] <= wall < change + self.deltas[i]:
                return wall - self.deltas[i]
        raise ValueError("No observed offset for local boundary")


class LocalDay(NamedTuple):
    day: date
    start: datetime
    end: datetime
    opening: datetime
    closing: datetime


def _local_day(day: date, offsets: Offsets) -> LocalDay:
    wall = utc_midnight(day)
    return LocalDay(
        day,
        offsets.boundary(wall),
        offsets.boundary(wall + DAY),
        offsets.boundary(wall + timedelta(hours=8)),
        offsets.boundary(wall + timedelta(hours=22), last=True),
    )


def _describe_gap(gap: repo.Gap) -> SignalGap:
    return SignalGap(
        start=gap.start,
        end=gap.end,
        minutes=(gap.end - gap.start).total_seconds() / 60 if gap.end else None,
        last_heart_rate_at=gap.last_hr,
        last_met_at=gap.last_met,
    )


def _fill_day(row: SignalGapDay, day: LocalDay, gaps: list[repo.Gap], minimum: timedelta, now: datetime) -> None:
    pending = (row.last_reading_at is None or row.last_reading_at < day.closing) and now < day.end + DAY
    row.status = "pending" if pending else "complete"
    longest = timedelta()
    for gap in gaps:
        until = gap.end or now
        if gap.start >= day.end or until <= day.start or (pending and gap.end is None):
            continue
        if until - gap.start >= minimum:
            row.gaps.append(_describe_gap(gap))
        overlap = min(until, day.closing) - max(gap.start, day.opening)
        if not pending and overlap > longest:
            longest = overlap
            row.longest_gap_start = gap.start
            row.longest_gap_end = gap.end
    if not pending:
        row.longest_gap_minutes = longest.total_seconds() / 60


def signal_gaps(
    db: DbSession, user_id: str, start: date, end: date, min_gap_minutes: int = 120, *, now: datetime | None = None
) -> SignalGapsResponse:
    now = (now or datetime.now(UTC)).astimezone(UTC)
    sources = repo.sources_for_user(db, user_id)
    cutoffs = repo.retention_cutoffs(db, sources)
    dates = [start + i * DAY for i in range((end - start).days + 1)]
    earliest, latest_date = start - LOOKBACK, end + LOOKBACK
    observations = {s.id: list(repo.offset_readings(db, s.id, earliest, latest_date, now)) for s in sources}
    fallback = None
    rows = []
    for source in sources:
        if not observations[source.id] and fallback is None:
            fallback = repo.shared_offsets(db, observations, earliest, latest_date, now)
        observed = observations[source.id] or fallback
        offsets = Offsets(observed) if observed else None
        local = {d: _local_day(d, offsets) for d in dates} if offsets else {}
        lo = local[start].start if local else utc_midnight(start) - OFFSET_REACH
        hi = local[end].end if local else utc_midnight(end + DAY) + OFFSET_REACH
        first, latest, kinds = repo.signal_bounds(db, source.id, lo, hi, now)
        if first is None or first >= hi:
            continue
        signals: list[Literal["heart_rate", "physical_effort"]] = []
        if repo.HR in kinds:
            signals.append("heart_rate")
        if repo.MET in kinds:
            signals.append("physical_effort")
        prior = repo.readings_before_days(db, source.id, [d.start for d in local.values()], now) if local else {}
        eligible = []
        for d in dates:
            day = local.get(d)
            # With no offset, omit only dates that certainly precede the first signal.
            if first >= (day.end if day else utc_midnight(d + DAY) + OFFSET_REACH):
                continue
            row = SignalGapDay(
                date=d,
                data_source_id=source.id,
                source=source_metadata(source),
                signals=signals,
                window_start=day.opening if day else None,
                window_end=day.closing if day else None,
                status="unavailable",
                longest_gap_minutes=None,
                longest_gap_start=None,
                longest_gap_end=None,
                last_reading_at=latest,
                gaps=[],
            )
            rows.append(row)
            if d < cutoffs[source.id]:
                continue
            if not day:
                row.status = "unknown_time_zone"
                continue
            before = prior[day.start]
            if before is None or before < day.start - LOOKBACK:
                row.status = "not_checked"
                continue
            eligible.append((day, row))

        for i in range(0, len(dates), 7):
            batch = [(day, row) for day, row in eligible if day.day in dates[i : i + 7]]
            if batch:
                gaps = repo.gap_slice(
                    db,
                    source.id,
                    batch[0][0].start,
                    batch[-1][0].end,
                    [(day.opening, day.closing) for day, _ in batch],
                    now,
                )
                for day, row in batch:
                    _fill_day(row, day, gaps, timedelta(minutes=min_gap_minutes), now)

    return SignalGapsResponse(data=sorted(rows, key=lambda r: (r.date, r.data_source_id)))
