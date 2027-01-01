"""One-off, undoable repair of computed daily totals that don't match the samples stored now (fork, rule 51).

Re-sending a sample with a corrected offset can move it to a neighbouring local day. The day it left used to keep its
old total, so both days counted the sample. New writes are fixed; this repairs the rows stored before. Samples are
only read, and every changed row is copied to series_aggregate_repair in the same transaction.
"""

import time
from collections import Counter, deque
from collections.abc import Callable, Collection, Iterator
from datetime import date, timedelta
from itertools import batched
from typing import NamedTuple
from uuid import UUID

from psycopg.errors import QueryCanceled
from sqlalchemy.exc import DBAPIError

from app.config import settings
from app.database import DbSession
from app.integrations import rollup_queue
from app.repositories.archival_repository import ArchivalSettingRepository
from app.repositories.series_aggregate_repair_repository import (
    MAX_DAYS_PER_RANGE,
    DayRow,
    FoundRow,
    Kind,
    SeriesAggregateRepairRepository,
)
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.services.sync_status_service import emit_data_changed
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

# How long a fix waits for the rollup to finish before the run ends, and how often it looks.
LOCK_WAIT_SECONDS = 100.0
_LOCK_POLL_SECONDS = 1.0
_SOURCES_PER_QUERY = 100
# Saved copies put back per transaction: each reads a day of samples.
_RESTORES_PER_COMMIT = 50
COPY_AGE = timedelta(days=30)
_OLD_COPIES_PER_COMMIT = 1000

_repo = SeriesAggregateRepairRepository()
_rollup_repo = SeriesRollupRepository()


class RollupBusyError(Exception):
    """A lock the repair or a restore needs was not free for as long as it waits, or was lost on the way."""


class Position(NamedTuple):
    """Where a run goes on: after the last finished data source, or inside the one it stopped in."""

    after: UUID | None = None
    # A source checked up to, but not including, this day. The days before it are right, and stay so.
    source_id: UUID | None = None
    day: date | None = None


class RepairRun(NamedTuple):
    position: Position
    # Rows by Kind (days if blocked), "days" changed, "sources" with wrong rows and those that "failed".
    done: Counter[str]
    finished: bool


def repair_sources(
    db: DbSession,
    start: Position,
    budget_seconds: float,
    keep_alive: Callable[[], bool] = lambda: True,
    dry_run: bool = False,
) -> RepairRun:
    """Repair the data sources from ``start`` on, up to a week of a source's days at a time, until the budget is
    spent, the lock is lost or the rollup stays busy. A run does at least one range of days, so even a source too large
    for one run gets done.

    A failing source is rolled back, logged and counted under "failed". A dry run only finds and counts: it can't
    tell which of the wrong days the repair will leave as "blocked".
    """
    deadline = time.monotonic() + budget_seconds
    done: Counter[str] = Counter()
    after = start.after
    stepped = False
    while batch := _repo.sources(db, after, _SOURCES_PER_QUERY):
        db.rollback()
        for source_id in batch:
            counts: Counter[str] = Counter()
            reached: date | None = None
            stopped = False
            try:
                first_day = start.day if source_id == start.source_id else None
                ranges = deque(_day_ranges(db, source_id, first_day))
                while ranges:
                    days = ranges.popleft()
                    reached = days[0]
                    if stepped and (time.monotonic() >= deadline or not keep_alive()):
                        stopped = True
                        break
                    try:
                        counts += _repair_range(db, source_id, days, dry_run)
                    except DBAPIError as exc:
                        # The statement timeout, in any step: a day at a time reads less.
                        if len(days) == 1 or not isinstance(exc.orig, QueryCanceled):
                            raise
                        db.rollback()
                        ranges.extendleft([day] for day in reversed(days))
                        continue
                    stepped = True
            except RollupBusyError:
                stopped = True
            except Exception as exc:
                db.rollback()
                counts["failed"] = 1
                # The type alone: an error's text can hold values.
                logger.error(
                    "Failed to repair daily totals of a data source",
                    data_source_id=str(source_id),
                    error_type=type(getattr(exc, "orig", None) or exc).__name__,
                    alert=True,
                )
            if any(counts[kind] for kind in Kind if kind is not Kind.KEPT):
                counts["sources"] = 1
                if counts["days"]:
                    logger.info(
                        "Repaired daily totals of a data source",
                        data_source_id=str(source_id),
                        days=counts["days"],
                        **{str(kind): counts[kind] for kind in Kind},
                    )
            done += counts
            if stopped:
                return RepairRun(Position(after, source_id, reached), done, False)
            after = source_id
            if time.monotonic() >= deadline or not keep_alive():
                return RepairRun(Position(after), done, False)
    db.rollback()
    return RepairRun(Position(after), done, True)


def _day_ranges(db: DbSession, source_id: UUID, first_day: date | None) -> Iterator[list[date]]:
    """The days the source has computed rows for, from ``first_day`` on, in ranges one statement can read."""
    days = _repo.row_days(db, source_id)
    db.rollback()
    found: list[date] = []
    for day in days:
        if first_day is not None and day < first_day:
            continue
        if found and (day - found[0]).days >= MAX_DAYS_PER_RANGE:
            yield found
            found = []
        found.append(day)
    if found:
        yield found


def _repair_range(db: DbSession, source_id: UUID, days: list[date], dry_run: bool) -> Counter[str]:
    found = _find(db, source_id, days)
    db.rollback()
    counts = Counter(str(row.kind) for row in found)
    wrong_days = sorted({row.day for row in found if row.kind is not Kind.KEPT})
    if dry_run or not wrong_days:
        return counts
    return Counter({str(Kind.KEPT): counts[Kind.KEPT]}) + _fix(db, source_id, wrong_days)


def _find(db: DbSession, source_id: UUID, days: list[date]) -> list[FoundRow]:
    """The rows of these days that don't match their samples, but for the days the repair leaves alone.

    An emptied row is kept if any of its samples moved to such a day: nothing could count them there.
    """
    open_days = _open_days(db, source_id, days)
    found = _repo.wrong_rows(db, source_id, open_days) if open_days else []
    moved_to = _repo.moved_to(db, [row.id for row in found if row.kind is Kind.EMPTIED])
    if not moved_to:
        return found
    reachable = set(_open_days(db, source_id, sorted(set().union(*moved_to.values()))))
    return [
        row
        if row.id not in moved_to
        else row._replace(moved_to=moved_to[row.id])
        if moved_to[row.id] <= reachable
        else row._replace(kind=Kind.KEPT)
        for row in found
    ]


def _open_days(db: DbSession, source_id: UUID, days: list[date]) -> list[date]:
    """These days without those whose samples were deleted on purpose, by retention or by the old archive: their rows
    can't be recalculated."""
    # The source's mark first: a finishing retention run moves the global cutoff before it clears the marks.
    mark = rollup_queue.source_deleted_before(source_id) or date.min
    frozen_before = max(mark, ArchivalSettingRepository().deleted_before(db) or date.min)
    fresh = [day for day in days if day >= frozen_before]
    archived = _repo.archive_days(db, source_id, fresh) if fresh else set()
    return [day for day in fresh if day not in archived]


def _fix(db: DbSession, source_id: UUID, days: list[date]) -> Counter[str]:
    """Correct the rows of these days in one transaction; returns them by kind and the days changed.

    An emptied row goes only together with the days its samples moved to, in this range or beside it: deleted alone,
    while such a day stays blocked, those samples would be in no total at all. A day that still has samples is put right
    whatever happens to the others.
    """
    token = _take_rollup_lock()
    try:
        # An SDK or COROS upload that moves samples holds this lock until it commits.
        attached = _rollup_repo._lock_mutable_source(db, source_id)
        user_id = _repo.owner(db, source_id)
        if not attached or user_id is None:
            db.rollback()
            return Counter()
        # What was found before the locks may have changed since.
        wrong = [row for row in _find(db, source_id, days) if row.kind is not Kind.KEPT]
        if not wrong:
            db.rollback()
            return Counter()
        beside = {day for row in wrong for day in row.moved_to} - set(days)
        # A day per statement, so this can't time out where the range itself didn't.
        found_beside: list[FoundRow] = []
        for day in sorted(beside):
            _keep_rollup_lock(token)
            found_beside += _find(db, source_id, [day])
        wrong += [row for row in found_beside if row.kind in (Kind.HIGH, Kind.LOW)]
        attempts = [(wrong, _correct(db, source_id, wrong, token))]
        if attempts[0][1] is None and len(groups := _groups(wrong)) > 1:
            attempts = [(rows, _correct(db, source_id, rows, token)) for rows in groups]
        changed = {day for _, days_changed in attempts for day in days_changed or ()}
        _keep_rollup_lock(token)
        _queue_merge(user_id, changed)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        rollup_queue.release_lock(token)
    # A day beside the range is counted with its own.
    blocked = sorted({row.day for rows, days_changed in attempts if days_changed is None for row in rows} & set(days))
    if changed:
        emit_data_changed(user_id, len(changed), source="rollup", operation="repair_series_aggregates")
    for day in blocked:
        logger.warning(
            "Left a wrong daily total as it was: correcting it would replace another day's",
            data_source_id=str(source_id),
            day=day.isoformat(),
        )
    corrected = Counter(str(row.kind) for rows, days_changed in attempts if days_changed is not None for row in rows)
    return corrected + Counter({"days": len(changed), str(Kind.BLOCKED): len(blocked)})


def _groups(wrong: list[FoundRow]) -> list[list[FoundRow]]:
    """The rows by day, with an emptied row and the days its samples moved to in one group."""
    groups: list[set[date]] = [{day} for day in sorted({row.day for row in wrong})]
    for row in wrong:
        together = {row.day, *row.moved_to}
        joined = [group for group in groups if group & together]
        groups = [group for group in groups if not group & together] + [together.union(*joined)]
    return [[row for row in wrong if row.day in group] for group in sorted(groups, key=min)]


def _correct(db: DbSession, source_id: UUID, wrong: list[FoundRow], token: str) -> set[date] | None:
    """Correct these rows and save the copies; returns the days changed. None, with nothing changed, if that would
    change or lose the row of any other day."""
    emptied = {row.id: row.moved_to for row in wrong if row.kind is Kind.EMPTIED}
    read = sorted({row.day for row in wrong}.union(*emptied.values()))
    _keep_rollup_lock(token)
    # A savepoint, so undoing it keeps the writer lock.
    savepoint = db.begin_nested()
    before = _repo.day_rows(db, source_id, read, lock=True)
    # A day the samples moved to may have no row of their series yet, so it wasn't found to be wrong.
    has_row = {(row.type_id, row.day) for row in before}
    without_row = {day for row in before for day in emptied.get(row.id, ()) if (row.type_id, day) not in has_row}
    recalculate = {row.day for row in wrong if row.kind is not Kind.EMPTIED} | without_row
    days = sorted({row.day for row in wrong} | without_row)
    # First, so the key of an emptied row is free for the day that now holds its samples.
    _repo.delete_rows(db, emptied.keys())
    _rollup_repo.recalculate_days(db, source_id, recalculate)
    after = _repo.day_rows(db, source_id, read)
    if not _keeps_other_days(before, after, days, emptied.keys()):
        savepoint.rollback()
        return None
    changed = _repo.save_changes(db, source_id, before, after)
    savepoint.commit()
    return changed


def _keeps_other_days(before: list[DayRow], after: list[DayRow], days: list[date], emptied: Collection[UUID]) -> bool:
    """Whether every row of a day not in ``days`` is unchanged and every series and day with a row still has one, but
    for the emptied rows deleted on purpose."""
    others_before, others_after = ({row for row in rows if row.day not in days} for rows in (before, after))
    had = {(row.type_id, row.day) for row in before if row.id not in emptied}
    return others_before == others_after and had <= {(row.type_id, row.day) for row in after}


def _take_rollup_lock() -> str:
    deadline = time.monotonic() + LOCK_WAIT_SECONDS
    while (token := rollup_queue.take_lock()) is None:
        if time.monotonic() >= deadline:
            raise RollupBusyError
        time.sleep(_LOCK_POLL_SECONDS)
    return token


def _keep_rollup_lock(token: str) -> None:
    """Start the rollup lock's time again: before each slow step, and after the last one, which leaves the commit far
    more time than it takes. If the lock was lost, a rollup or retention run may have started: the caller rolls back,
    and a later run does the range again."""
    if not rollup_queue.extend_lock(token):
        raise RollupBusyError


def _queue_merge(user_id: str, days: Collection[date]) -> None:
    """Queue changed days for the merge, older ones too: a merged total already stored for one would stay wrong.

    Before the commit: if Redis fails, the change is rolled back and found again later. No run takes the days off the
    queue while the caller holds the rollup lock, and merging a day that didn't change is harmless."""
    if settings.reconcile_enabled:
        rollup_queue.queue_reconcile_days((user_id, day) for day in sorted(days))


def delete_old_copies(db: DbSession, budget_seconds: float) -> int:
    """Delete the saved copies older than COPY_AGE, a batch per commit."""
    deadline = time.monotonic() + budget_seconds
    deleted = 0
    while rows := _repo.delete_old_copies(db, COPY_AGE, _OLD_COPIES_PER_COMMIT):
        db.commit()
        deleted += rows
        if time.monotonic() >= deadline:
            break
    db.rollback()
    return deleted


def restore_copies(db: DbSession, keep_alive: Callable[[], bool] = lambda: True, dry_run: bool = False) -> Counter[str]:
    """Put the rows the repair changed back, where nothing has changed the day since; new data always wins.

    Returns the copies "restored" and "skipped", and the sources that "failed". Raises RollupBusyError when the rollup
    doesn't free its lock; what was put back until then stays, and a later run goes on with the rest. A dry run counts
    a row as skipped if another has to be put back before it.
    """
    done: Counter[str] = Counter()
    sources = _repo.sources_to_restore(db)
    db.rollback()
    for source_id in sources:
        try:
            left = _repo.copies_to_restore(db, source_id)
            db.rollback()
            again = True
            while left and again:
                skipped: list[tuple[UUID, date]] = []
                for batch in batched(left, _RESTORES_PER_COMMIT):
                    if not keep_alive():
                        raise RollupBusyError
                    not_restored = _restore_batch(db, source_id, list(batch), dry_run)
                    done["restored"] += len(batch) - len(not_restored)
                    skipped += not_restored
                # Putting one row back can free the key another needs, when the repair moved both.
                again = not dry_run and len(skipped) < len(left)
                left = skipped
            done["skipped"] += len(left)
        except RollupBusyError:
            raise
        except Exception as exc:
            db.rollback()
            done["failed"] += 1
            logger.error(
                "Failed to restore daily totals of a data source",
                data_source_id=str(source_id),
                error_type=type(getattr(exc, "orig", None) or exc).__name__,
            )
    return done


def _restore_batch(
    db: DbSession, source_id: UUID, copies: list[tuple[UUID, date]], dry_run: bool
) -> list[tuple[UUID, date]]:
    """Put these copies back; returns those skipped."""
    if dry_run:
        try:
            waiting = _waiting_days(source_id, copies)
            return [(id_, day) for id_, day in copies if day in waiting or not _repo.can_restore(db, id_)]
        finally:
            db.rollback()
    token = _take_rollup_lock()
    try:
        skipped = copies
        if _rollup_repo._lock_mutable_source(db, source_id):
            waiting = _waiting_days(source_id, copies)
            skipped = []
            for id_, day in copies:
                _keep_rollup_lock(token)
                if day in waiting or not _repo.restore(db, id_):
                    skipped.append((id_, day))
            _keep_rollup_lock(token)
            if user_id := _repo.owner(db, source_id):
                _queue_merge(user_id, {day for _, day in set(copies) - set(skipped)})
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        rollup_queue.release_lock(token)
    return skipped


def _waiting_days(source_id: UUID, copies: list[tuple[UUID, date]]) -> set[date]:
    """Days with new samples the rollup has not counted yet."""
    days = [day for _, day in copies]
    return rollup_queue.queued_days([source_id], min(days), max(days)).of(source_id)
