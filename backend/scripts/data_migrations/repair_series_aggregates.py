#!/usr/bin/env python3
"""Queue the repair of computed daily totals that no longer match their samples, or undo it (fork).

The why and the rules are in app/services/series_aggregate_repair.py. The repair_series_aggregates Celery task
recalculates the wrong totals and deletes those of days whose samples all moved to another day, a few minutes at a
time, so startup does not wait for it. Queued at every startup until the task records it as done (data_migration).
It keeps a copy of every row it changes for 30 days.

--dry-run counts the rows the repair would change, here and without writing.
--restore puts the saved rows back, by hand only and once the repair is done; it skips every day that has changed since.
--restore --dry-run counts what that would put back.

Usage (inside Docker):
    docker compose exec app uv run python scripts/data_migrations/repair_series_aggregates.py --dry-run
    docker compose exec app uv run python scripts/data_migrations/repair_series_aggregates.py
    docker compose exec app uv run python scripts/data_migrations/repair_series_aggregates.py --restore --dry-run
    docker compose exec app uv run python scripts/data_migrations/repair_series_aggregates.py --restore
"""

import argparse
import math
from collections import Counter

from app.database import SessionLocal
from app.integrations import redis_lock
from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks.repair_series_aggregates_task import (
    LOCK_KEY,
    LOCK_TTL_SECONDS,
    MIGRATION,
    bound_statements,
    repair_series_aggregates,
)
from app.repositories.data_migration_repository import DataMigrationRepository
from app.services.series_aggregate_repair import Position, RollupBusyError, repair_sources, restore_copies


def dry_run_repair() -> Counter[str]:
    with SessionLocal() as db:
        bound_statements(db, read_only=True)
        done = repair_sources(db, Position(), math.inf, dry_run=True).done
    print(
        f"Would repair daily totals: {done['high']} too high, {done['low']} too low, {done['emptied']} emptied days "
        f"to delete; {done['kept']} emptied days left as they are. "
        f"Sources: {done['sources']} with wrong totals, {done['failed']} failed.\n"
        "The repair leaves a wrong day as it is, and counts it as blocked, if correcting it would replace the total of "
        "another day. This count can't tell which those are.\n\nDry run: no changes made."
    )
    return done


def restore(dry_run: bool) -> Counter[str]:
    # The repair's own lock: neither a repair nor the deletion of old copies runs meanwhile.
    token = redis_lock.acquire(LOCK_KEY, LOCK_TTL_SECONDS)
    if token is None:
        raise SystemExit(f"{MIGRATION}: a run is in progress, try again later.")
    try:
        with SessionLocal() as db:
            bound_statements(db, read_only=dry_run)
            if not DataMigrationRepository().is_completed(db, MIGRATION):
                raise SystemExit(f"{MIGRATION}: not finished yet, nothing restored.")
            db.rollback()
            done = restore_copies(db, lambda: redis_lock.extend(LOCK_KEY, token, LOCK_TTL_SECONDS), dry_run)
    except RollupBusyError:
        raise SystemExit(f"{MIGRATION}: stopped, a lock was not free. Run --restore again for the rest.") from None
    finally:
        redis_lock.release(LOCK_KEY, token)
    print(
        f"{'Would restore' if dry_run else 'Restored'} daily totals: {done['restored']} restored, "
        f"{done['skipped']} skipped, {done['failed']} sources failed."
        + ("\n\nDry run: no changes made." if dry_run else "")
    )
    return done


def queue() -> None:
    with SessionLocal() as db:
        if DataMigrationRepository().is_completed(db, MIGRATION):
            print(f"{MIGRATION}: already completed, skipping.")
            return
    # Outside the app, the Celery app is not configured yet: without this .delay() goes to the default broker.
    create_celery()
    repair_series_aggregates.delay()
    print(f"{MIGRATION}: queued.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="Count the rows that would change without writing")
    parser.add_argument("--restore", action="store_true", help="Put the rows the repair changed back")
    args = parser.parse_args()
    if args.restore:
        restore(args.dry_run)
    elif args.dry_run:
        dry_run_repair()
    else:
        queue()
