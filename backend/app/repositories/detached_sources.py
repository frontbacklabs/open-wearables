"""Data sources whose owner asked for deletion: detached in the request, purged in the background (fork)."""

from collections.abc import Generator, Iterable
from contextlib import contextmanager
from typing import NamedTuple, cast
from uuid import UUID

from psycopg.errors import DeadlockDetected, LockNotAvailable
from sqlalchemy import CursorResult, TextClause, bindparam, select, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.exc import OperationalError

from app.database import DbSession
from app.models import DataSource
from app.utils.exceptions import ServiceUnavailableError

# Each sample costs an owner FK check and often a random read, so a statement stays far below the
# 15 s statement timeout even when no row is cached.
SAMPLE_BATCH_SIZE = 5_000
# An event takes its details, aggregates and scores with it, so fewer go per statement.
CHILD_BATCH_SIZE = 1_000
# Below the 15 s statement timeout, so a wait ends in a clear error the caller can retry.
LOCK_TIMEOUT = "5s"

# Every table with a data_source_id. Events come before health scores, which their cascade also deletes.
_CHILD_TABLES = (
    "event_record",
    "series_aggregate",
    "data_point_series_archive",
    "series_sample_backup",
    "health_score",
)

# A physical row address is only used within the statement that selected it.
_DELETE_SAMPLES = text("""
    DELETE FROM series_sample WHERE ctid = ANY(ARRAY(
        SELECT ctid FROM series_sample WHERE data_source_id = :source
        ORDER BY series_type_definition_id, recorded_at LIMIT :batch_size
    ))
""")
_DELETE_CHILDREN = {
    table: text(f"""
        DELETE FROM {table} WHERE ctid = ANY(ARRAY(
            SELECT ctid FROM {table} WHERE data_source_id = :source LIMIT :batch_size
        ))
    """)
    for table in _CHILD_TABLES
}
# FOR UPDATE keeps writers from adding children until the batch commits; SKIP LOCKED leaves a busy source for later.
_LOCK_DETACHED = text("SELECT 1 FROM data_source WHERE id = :source AND user_id IS NULL FOR UPDATE SKIP LOCKED")
_CHILDLESS = " AND ".join(
    f"NOT EXISTS (SELECT 1 FROM {table} c WHERE c.data_source_id = d.id)" for table in ("series_sample", *_CHILD_TABLES)
)
_DELETE_SOURCE = text(f"DELETE FROM data_source d WHERE d.id = :source AND d.user_id IS NULL AND {_CHILDLESS}")
_DETACHED = text("""
    SELECT id, provider FROM data_source
    WHERE user_id IS NULL AND id <> ALL(:seen) ORDER BY id LIMIT :limit
""").bindparams(bindparam("seen", type_=ARRAY(PGUUID(as_uuid=True))))


@contextmanager
def deletion_lock_timeout(db: DbSession) -> Generator[None]:
    """Bound every lock wait of a deletion's transaction, which the block has to commit.

    A sync writing the same sources can hold their locks. Giving up changes nothing, so the caller can retry.
    """
    db.execute(text("SELECT set_config('lock_timeout', :timeout, true)"), {"timeout": LOCK_TIMEOUT})
    try:
        yield
    except OperationalError as exc:
        db.rollback()
        if isinstance(exc.orig, LockNotAvailable | DeadlockDetected):
            raise ServiceUnavailableError("A sync is writing this data. No data was deleted, try again.") from exc
        raise


def attached_sources(db: DbSession, source_ids: Iterable[UUID]) -> set[UUID]:
    """The sources that still have an owner, as committed now: a sync can hold the id of a detached one."""
    ids = set(source_ids)
    if not ids:
        return set()
    return set(db.scalars(select(DataSource.id).where(DataSource.id.in_(ids), DataSource.user_id.is_not(None))))


class PurgedBatch(NamedTuple):
    table: str
    rows: int

    @property
    def finished(self) -> bool:
        return self.table == "data_source" and self.rows > 0


class DetachedSourceRepository:
    def next_sources(self, db: DbSession, seen: Iterable[UUID], limit: int) -> list[tuple[UUID, str]]:
        """(id, provider) of detached sources not in ``seen``, by id."""
        return [(row.id, row.provider) for row in db.execute(_DETACHED, {"seen": list(seen), "limit": limit})]

    def purge_batch(self, db: DbSession, source_id: UUID) -> PurgedBatch | None:
        """Delete the source's next batch of children, or the source itself once it has none left.

        The caller commits after each batch. None when the source is locked by another transaction, gone, or
        not detached. A batch of no rows means a writer updated the selected rows meanwhile: call again.
        """
        params = {"source": source_id}
        if db.scalar(_LOCK_DETACHED, params) is None:
            return None
        # Samples first on every call, so those a writer added since the last batch go too.
        if rows := _rowcount(db, _DELETE_SAMPLES, {**params, "batch_size": SAMPLE_BATCH_SIZE}):
            return PurgedBatch("series_sample", rows)
        for table, statement in _DELETE_CHILDREN.items():
            if rows := _rowcount(db, statement, {**params, "batch_size": CHILD_BATCH_SIZE}):
                return PurgedBatch(table, rows)
        return PurgedBatch("data_source", _rowcount(db, _DELETE_SOURCE, params))


def _rowcount(db: DbSession, statement: TextClause, params: dict) -> int:
    return cast(CursorResult, db.execute(statement, params)).rowcount


detached_source_repository = DetachedSourceRepository()
