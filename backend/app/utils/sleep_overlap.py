"""Tell overlapping sleep sessions apart from separate ones, so no time asleep is counted twice."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from fractions import Fraction
from uuid import UUID

from app.models import EventRecord
from app.schemas.model_crud.activities import EventRecordCreate
from app.schemas.model_crud.activities.sleep import SleepStage


def overlap(start: datetime, end: datetime, other_start: datetime, other_end: datetime) -> timedelta:
    """How long two windows overlap; zero when they only touch, or when either has no length."""
    return max(min(end, other_end) - max(start, other_start), timedelta(0))


# ----------------------------------------------------------------------------
# Reading: what each stored session counts for
# ----------------------------------------------------------------------------


@dataclass(frozen=True)
class SleepSpan:
    id: UUID
    start: datetime
    end: datetime
    asleep_seconds: int
    created_at: datetime


def counted_shares(sessions: Iterable[SleepSpan]) -> dict[UUID, Fraction]:
    """The share of each session, 0 to 1, that no session counted before it covers.

    The longest asleep counts first; of equals the most recently created, then the lowest id. A copy inside a
    longer session counts for nothing, two sleeps overlapping by minutes lose those minutes only.
    """
    newest_first = sorted(sessions, key=lambda s: (s.created_at, -s.id.int), reverse=True)
    shares: dict[UUID, Fraction] = {}
    covered: list[tuple[datetime, datetime]] = []  # disjoint
    for session in sorted(newest_first, key=lambda s: s.asleep_seconds, reverse=True):
        start, end = session.start, session.end
        if end <= start:
            # Nothing to take a fraction of: it counts unless it lies inside a counted window
            shares[session.id] = Fraction(not any(other[0] < start < other[1] for other in covered))
            continue
        free = (end - start) - sum((overlap(start, end, *other) for other in covered), timedelta(0))
        shares[session.id] = Fraction(free // timedelta.resolution, (end - start) // timedelta.resolution)
        joined = [other for other in covered if overlap(start, end, *other)]
        covered = [other for other in covered if other not in joined]
        covered.append((min([start, *(s for s, _ in joined)]), max([end, *(e for _, e in joined)])))
    return shares


def weighted_sum(values: Iterable[tuple[int | None, Fraction]]) -> Fraction | None:
    """Exact sum of the values by their session's share, for seconds that are still to become minutes; None when
    no counted session has one."""
    counted = [value * share for value, share in values if value is not None and share > 0]
    return sum(counted, Fraction(0)) if counted else None


def weighted_total(values: Iterable[tuple[int | None, Fraction]]) -> int | None:
    """``weighted_sum`` rounded half up once, to the unit of the values."""
    total = weighted_sum(values)
    return None if total is None else int(total + Fraction(1, 2))


# ----------------------------------------------------------------------------
# Writing: which delivery of a night stands
# ----------------------------------------------------------------------------


def sleep_state_rank(provider_state: str | None) -> int:
    """How settled a night is by the state its provider sent (Garmin's validation); a higher one is kept."""
    if provider_state == "AUTO_TENTATIVE":
        return 0
    return 1 if provider_state and provider_state.endswith("_TENTATIVE") else 2


@dataclass(frozen=True)
class SleepDelivery:
    """A sleep or nap as a provider sent it."""

    record: EventRecordCreate
    is_nap: bool
    provider_state: str | None

    @property
    def rank(self) -> int:
        return sleep_state_rank(self.provider_state)

    def overlap_with(self, start: datetime, end: datetime) -> timedelta:
        return overlap(self.record.start_datetime, self.record.end_datetime, start, end)

    def is_same_sleep(self, other: "SleepDelivery") -> bool:
        """The same external_id or overlapping windows; the caller compares one user's sleep from one provider."""
        if self.is_nap != other.is_nap:
            return False
        if self.record.external_id and self.record.external_id == other.record.external_id:
            return True
        return bool(self.overlap_with(other.record.start_datetime, other.record.end_datetime))


@dataclass(frozen=True)
class StoredSleep:
    """A sleep or nap as it is stored."""

    record: EventRecord
    is_nap: bool
    provider_state: str | None

    @property
    def rank(self) -> int:
        return sleep_state_rank(self.provider_state)


@dataclass
class SleepReplacement:
    """What became of a batch once its overlaps are resolved. A delivery named in none of these is left out."""

    # New sleeps, still to store
    records: list[EventRecordCreate] = field(default_factory=list)
    # Delivery id -> id of the stored record that has taken its id and window; only its details are still to store
    placed: dict[UUID, UUID] = field(default_factory=dict)
    # Of the placed, the records that stand for another delivery than before: none of their old details may stay
    replaced: set[UUID] = field(default_factory=set)


def standing_deliveries(deliveries: Sequence[SleepDelivery]) -> list[SleepDelivery]:
    """One delivery per sleep of one user and provider: the highest rank, then the last sent. Keeps their order."""
    standing: list[tuple[int, SleepDelivery]] = []
    for position, delivery in sorted(enumerate(deliveries), key=lambda d: (d[1].rank, d[0]), reverse=True):
        if not any(delivery.is_same_sleep(other) for _, other in standing):
            standing.append((position, delivery))
    return [delivery for _, delivery in sorted(standing, key=lambda d: d[0])]


# Stored stages further apart than this belong to different sessions of a merged night
_SESSION_GAP = timedelta(minutes=1)


def stages_outside_session(stages: list[SleepStage], start: datetime, end: datetime) -> list[SleepStage]:
    """The stored stages of a merged night's other sessions, without the copies of the one at [start, end].

    A stored session is a run of stages without a gap. It is the delivered one when they share at least half
    of the shorter of the two. Repeated copies of a stage count once.
    """
    distinct = sorted({(s.start_time, s.end_time, s.stage): s for s in stages}.values(), key=lambda s: s.start_time)
    runs: list[list[SleepStage]] = []
    run_end: datetime | None = None
    for stage in distinct:
        if run_end is None or stage.start_time - run_end > _SESSION_GAP:
            runs.append([])
            run_end = stage.end_time
        runs[-1].append(stage)
        run_end = max(run_end, stage.end_time)
    kept: list[SleepStage] = []
    for run in runs:
        run_start, run_end = run[0].start_time, max(s.end_time for s in run)
        shared = min(run_end, end) - max(run_start, start)
        if shared <= timedelta(0) or shared < min(run_end - run_start, end - start) / 2:
            kept += run
    return kept
