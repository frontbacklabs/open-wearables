"""Fork: build an Oura night from the sessions Oura returns for it (FRO-12124)."""

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.schemas.model_crud.activities.sleep import SleepStage
from app.utils.dates import parse_iso_datetime
from app.utils.sleep_overlap import SleepSpan, counted_shares, weighted_total

SleepSession = tuple[EventRecordCreate, EventRecordDetailCreate]

_MINUTES = (
    "sleep_total_duration_minutes",
    "sleep_time_in_bed_minutes",
    "sleep_deep_minutes",
    "sleep_light_minutes",
    "sleep_rem_minutes",
    "sleep_awake_minutes",
)


def as_datetime(value: str | datetime | None) -> datetime | None:
    """None when unreadable; UTC when it has no offset, because such a time cannot be compared with the others."""
    parsed = value if isinstance(value, datetime) else parse_iso_datetime(value)
    return parsed.replace(tzinfo=timezone.utc) if parsed and parsed.tzinfo is None else parsed


def sessions_of_nights_on(
    raw: list[dict[str, Any]], first: str, last: str, gap_minutes: int, stored: Sequence[tuple[datetime, datetime]]
) -> list[dict[str, Any]]:
    """The sessions of every night that has one on a day from first to last (YYYY-MM-DD).

    Storing a night deletes the stored sleeps it shares time with. Such a stored sleep can hold time of another
    night too, so that night comes along to be stored again.
    """
    gap = timedelta(minutes=gap_minutes)
    nights: list[tuple[datetime, datetime, list[dict[str, Any]]]] = []
    timed = []
    dropped = []
    for item in raw:
        start, end = as_datetime(item.get("bedtime_start")), as_datetime(item.get("bedtime_end"))
        if not start or not end:
            continue
        # A false detection or deleted session must not join two nights
        if item.get("type") not in {"rest", "deleted"}:
            timed.append((start, end, item))
        elif first <= (item.get("day") or first) <= last:
            dropped.append((start, end))
    for start, end, item in sorted(timed, key=lambda t: t[:2]):
        if nights and start <= nights[-1][1] + gap:
            nights[-1] = (nights[-1][0], max(nights[-1][1], end), [*nights[-1][2], item])
        else:
            nights.append((start, end, [item]))

    chosen = {
        n for n, (_, _, items) in enumerate(nights) if any(not i.get("day") or first <= i["day"] <= last for i in items)
    }
    touching = [{n for n, (a, b, _) in enumerate(nights) if a < end and b > start} for start, end in stored]
    # A stored sleep can still hold a session that was deleted since, so what is left of it is stored again
    for (start, end), group in zip(stored, touching):
        if any(a < end and b > start for a, b in dropped):
            chosen |= group
    while more := {n for group in touching if group & chosen for n in group} - chosen:
        chosen |= more
    return [item for n in sorted(chosen) for item in nights[n][2]]


def group_nights(sessions: Sequence[SleepSession], gap_minutes: int) -> list[list[SleepSession]]:
    """Sessions at most the gap apart make one night. In time order."""
    gap = timedelta(minutes=gap_minutes)
    nights: list[list[SleepSession]] = []
    night_end: datetime | None = None
    for session in sorted(sessions, key=lambda s: (s[0].start_datetime, s[0].end_datetime)):
        start, end = session[0].start_datetime, session[0].end_datetime
        if night_end is None or start > night_end + gap:
            nights.append([])
            night_end = end
        nights[-1].append(session)
        night_end = max(night_end, end)
    return nights


def merge_night(sessions: Sequence[SleepSession]) -> SleepSession:
    """One record for the night: minutes add up, and time two sessions share counts once.

    The longest session, a main sleep before a nap, gives the night its id and its latency.
    """
    if len(sessions) == 1:
        return sessions[0]
    ranked = sorted(
        sessions,
        key=lambda s: (not s[1].is_nap, s[1].sleep_total_duration_minutes or 0, s[0].external_id or ""),
        reverse=True,
    )
    record, detail = ranked[0]
    start = min(r.start_datetime for r, _ in sessions)
    end = max(r.end_datetime for r, _ in sessions)
    shares = counted_shares(
        SleepSpan(
            r.id,
            r.start_datetime,
            r.end_datetime,
            _asleep_seconds(r, d),
            r.start_datetime,
        )
        for r, d in sessions
    )
    scored = [
        (float(score), in_bed)
        for _, d in sessions
        if (score := d.sleep_efficiency_score) is not None
        and 0 <= score <= 100
        and (in_bed := d.sleep_time_in_bed_minutes)
    ]
    weight = sum(in_bed for _, in_bed in scored)
    by_length = sorted(sessions, key=lambda s: _asleep_seconds(*s), reverse=True)
    night = record.model_copy(
        update={"start_datetime": start, "end_datetime": end, "duration_seconds": int((end - start).total_seconds())}
    )
    return night, detail.model_copy(
        update={name: weighted_total([(getattr(d, name), shares[r.id]) for r, d in sessions]) for name in _MINUTES}
        | {
            "sleep_efficiency_score": Decimal(str(round(sum(s * b for s, b in scored) / weight, 2)))
            if weight
            else None,
            "is_nap": all(d.is_nap for _, d in sessions),
            "sleep_stages": _stages(by_length),
        }
    )


def _asleep_seconds(record: EventRecordCreate, detail: EventRecordDetailCreate) -> int:
    total = detail.sleep_total_duration_minutes
    return total * 60 if total is not None else record.duration_seconds or 0


def _stages(sessions: Sequence[SleepSession]) -> list[SleepStage]:
    """The sessions' stages, without the time an earlier session in the list covers."""
    result: list[SleepStage] = []
    covered: list[tuple[datetime, datetime]] = []
    for record, detail in sessions:
        pieces = [(s.stage, s.start_time, s.end_time) for s in detail.sleep_stages or []]
        for start, end in covered:
            pieces = [
                piece
                for stage, a, b in pieces
                for piece in ((stage, a, min(b, start)), (stage, max(a, end), b))
                if piece[1] < piece[2]
            ]
        result += [SleepStage(stage=stage, start_time=a, end_time=b) for stage, a, b in pieces]
        covered.append((record.start_datetime, record.end_datetime))
    return sorted(result, key=lambda s: s.start_time)
