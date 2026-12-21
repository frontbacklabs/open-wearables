"""Session attribution for fork providers, in the sample writer's transaction."""

from uuid import UUID

from sqlalchemy import and_, select, text

from app.database import DbSession
from app.models import DataSource, SampleOwner, SeriesSample
from app.schemas.enums import ProviderName

OWNER_PROVIDERS = {"eight_sleep", "orion_sleep", "coros", "throne"}
_DELETE_BATCH_SIZE = 250_000
HAS_LEGACY_ID = "external_id" in SeriesSample.__table__.c
# Lock samples in bulk merge order, then their links. PostgreSQL rechecks only
# locked rows after waiting, so an unlocked join can return the previous owner.
SAMPLE_ORDER = (SeriesSample.data_source_id, SeriesSample.series_type_definition_id, SeriesSample.recorded_at)
SAMPLE_KEY = and_(
    SampleOwner.data_source_id == SeriesSample.data_source_id,
    SampleOwner.series_type_definition_id == SeriesSample.series_type_definition_id,
    SampleOwner.recorded_at == SeriesSample.recorded_at,
)


def delete_samples_before_cascade(db: DbSession, user_id: str, provider: ProviderName | None = None) -> None:
    """Bound the per-row owner FK work under the statement timeout, even for unlinked samples.

    Lock sources in a stable order so they cannot change owners during the purge.
    Keep every batch in the parent's transaction. The final cascade catches stragglers.
    """
    sources = select(DataSource.id).where(DataSource.user_id == user_id)
    if provider is not None:
        sources = sources.where(DataSource.provider == provider)
    # Only use physical row addresses within the statement that selected them.
    batch = text("""
        DELETE FROM series_sample WHERE ctid = ANY(ARRAY(
            SELECT ctid FROM series_sample WHERE data_source_id = :source
            ORDER BY series_type_definition_id, recorded_at LIMIT :batch_size
        ))
    """)
    for source in db.scalars(sources.order_by(DataSource.id).with_for_update()):
        while True:
            result = db.connection().execute(batch, {"source": source, "batch_size": _DELETE_BATCH_SIZE})
            if result.rowcount < _DELETE_BATCH_SIZE:
                break


def write_staged_owners(db: DbSession, owned: list[UUID]) -> None:
    """Use the same deduplicated rows, including unchanged conflicts and ownerless rewrites."""
    if not owned:
        return
    db.execute(
        text("""
            WITH staged AS (
                SELECT * FROM series_sample_staging WHERE data_source_id = ANY(CAST(:sources AS uuid[]))
            ), cleared AS (
                DELETE FROM sample_owner o USING staged s
                WHERE s.owner_id IS NULL AND o.data_source_id = s.data_source_id
                  AND o.series_type_definition_id = s.series_type_definition_id AND o.recorded_at = s.recorded_at
            )
            INSERT INTO sample_owner (data_source_id, series_type_definition_id, recorded_at, owner_id)
            SELECT data_source_id, series_type_definition_id, recorded_at, owner_id
            FROM staged WHERE owner_id IS NOT NULL
            ON CONFLICT (data_source_id, series_type_definition_id, recorded_at)
            DO UPDATE SET owner_id = excluded.owner_id WHERE sample_owner.owner_id IS DISTINCT FROM excluded.owner_id
        """),
        {"sources": owned},
    )
