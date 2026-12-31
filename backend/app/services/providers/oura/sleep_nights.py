"""Fork: build an Oura night from the sessions Oura returns for it (FRO-12124)."""

from collections.abc import Collection, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from typing import Any
from uuid import UUID

from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.schemas.model_crud.activities.sleep import SleepStage
from app.utils.dates import parse_iso_datetime
from app.utils.sleep_overlap import SleepSpan, counted_shares, weighted_total

SleepSession = tuple[EventRecordCreate, EventRecordDetailCreate]
StoredSleep = tuple[datetime, datetime, str | None]  # start, end, external id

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


def sleep_day(item: dict[str, Any]) -> datetime | None:
    """The day Oura gives a session, or the local day it ended on."""
    return as_datetime(item.get("day")) or as_datetime(item.get("bedtime_end"))


def _holds(stored: StoredSleep, start: datetime, end: datetime, ids: Collection[str | None]) -> bool:
    """Whether storing a night with these times and sessions replaces the stored sleep."""
    return (start < stored[1] and end > stored[0]) or (stored[2] is not None and stored[2] in ids)


def sessions_of_nights_on(
    raw: list[dict[str, Any]], first: date, last: date, gap_minutes: int, stored: Sequence[StoredSleep]
) -> list[dict[str, Any]]:
    """The sessions of every night that has one on a day from first to last.

    Storing a night replaces the stored sleeps that `_holds` finds. Such a stored sleep can hold time of another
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
        asked = first <= (sleep_day(item) or end).date() <= last
        # A false detection or deleted session must not join two nights
        if item.get("type") not in {"rest", "deleted"}:
            timed.append((start, end, asked, item))
        elif asked:
            dropped.append((start, end, [item.get("id")]))
    chosen = set()
    for start, end, asked, item in sorted(timed, key=lambda t: t[:2]):
        if nights and start <= nights[-1][1] + gap:
            nights[-1] = (nights[-1][0], max(nights[-1][1], end), [*nights[-1][2], item])
        else:
            nights.append((start, end, [item]))
        if asked:
            chosen.add(len(nights) - 1)

    touching = [
        {n for n, (start, end, items) in enumerate(nights) if _holds(sleep, start, end, [i.get("id") for i in items])}
        for sleep in stored
    ]
    # A stored sleep can still hold a session that was deleted since, so what is left of it is stored again
    for sleep, group in zip(stored, touching):
        if any(_holds(sleep, *gone) for gone in dropped):
            chosen |= group
    while more := {n for group in touching if group & chosen for n in group} - chosen:
        chosen |= more
    return [item for n in sorted(chosen) for item in nights[n][2]]


def session_ids(night: Sequence[SleepSession]) -> list[str]:
    return [record.external_id for record, _ in night if record.external_id]


def nights_to_store_together(
    nights: Sequence[list[SleepSession]], stored: Sequence[StoredSleep]
) -> list[list[list[SleepSession]]]:
    """Nights that replace the same stored sleep, in one batch: a failed save must not lose a part of it."""
    batches = [[night] for night in nights]
    for sleep in stored:
        shared, others = [], []
        for batch in batches:
            holds = any(
                _holds(
                    sleep,
                    min(record.start_datetime for record, _ in night),
                    max(record.end_datetime for record, _ in night),
                    session_ids(night),
                )
                for night in batch
            )
            (shared if holds else others).append(batch)
        if len(shared) > 1:
            batches = [*others, [night for batch in shared for night in batch]]
    return batches


def group_nights(sessions: Sequence[SleepSession], gap_minutes: int) -> list[list[SleepSession]]:
    """Sessions at most the gap apart make one night. In time order, then by id, so that a night is always the same."""
    gap = timedelta(minutes=gap_minutes)
    nights: list[list[SleepSession]] = []
    night_end: datetime | None = None
    for session in sorted(sessions, key=lambda s: (s[0].start_datetime, s[0].end_datetime, s[0].external_id or "")):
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
    shares = _shares(sessions)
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


def night_vitals(
    sessions: Sequence[tuple[dict[str, Any], EventRecordCreate, EventRecordDetailCreate]],
) -> dict[str, Decimal | None]:
    """The night's lowest heart rate, and its breathing rate with each session weighted by its time asleep.

    As in `merge_night`, time two sessions share counts once, for the longest. A rate that only wholly covered
    sessions have still stands.
    """
    shares = _shares([(record, detail) for _, record, detail in sessions])
    lowest = [Decimal(str(v)) for item, _, _ in sessions if (v := item.get("lowest_heart_rate")) is not None]
    breath = [
        (Fraction(str(v)), _asleep_seconds(record, detail) or 1, shares[record.id])
        for item, record, detail in sessions
        if (v := item.get("average_breath")) is not None
    ]
    weighted = [(v, seconds * share) for v, seconds, share in breath if share] or [(v, s) for v, s, _ in breath]
    average = sum(v * w for v, w in weighted) / Fraction(sum(w for _, w in weighted)) if weighted else None
    return {
        "lowest_heart_rate": min(lowest, default=None),
        "average_breath": None if average is None else Decimal(average.numerator) / average.denominator,
    }


def _shares(sessions: Sequence[SleepSession]) -> dict[UUID, Fraction]:
    """Of equally long sessions the first in the list counts first, as in `_stages`: their record ids are random."""
    first = sessions[0][0].start_datetime
    shares = counted_shares(
        SleepSpan(UUID(int=i), r.start_datetime, r.end_datetime, _asleep_seconds(r, d), first)
        for i, (r, d) in enumerate(sessions)
    )
    return {record.id: shares[UUID(int=i)] for i, (record, _) in enumerate(sessions)}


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
