"""Session attribution for fork providers, in the sample writer's transaction."""

from uuid import UUID

from sqlalchemy import and_, text

from app.database import DbSession
from app.models import SampleOwner, SeriesSample

OWNER_PROVIDERS = {"eight_sleep", "orion_sleep", "coros", "throne"}
# Lock samples in bulk merge order, then their links. PostgreSQL rechecks only
# locked rows after waiting, so an unlocked join can return the previous owner.
SAMPLE_ORDER = (SeriesSample.data_source_id, SeriesSample.series_type_definition_id, SeriesSample.recorded_at)
SAMPLE_KEY = and_(
    SampleOwner.data_source_id == SeriesSample.data_source_id,
    SampleOwner.series_type_definition_id == SeriesSample.series_type_definition_id,
    SampleOwner.recorded_at == SeriesSample.recorded_at,
)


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
