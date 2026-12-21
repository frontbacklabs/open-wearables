"""Only migrations f09130aa1201 and f09153aa1201 may call this frozen bridge.

Never rerun the copy once code stops writing external_id. Even a missing
link may be intentional after link-only writes begin.
"""

from sqlalchemy import Connection, inspect, text

# Keep each sample probe parameterized by source (OFFSET 0 prevents flattening).
# Lock changed samples before touching links, in the same order as bulk ingestion.
_COPY = text("""
    WITH changed AS MATERIALIZED (
        SELECT s.*
        FROM (
            SELECT id FROM data_source
            WHERE provider IN ('eight_sleep', 'orion_sleep', 'coros', 'throne')
              AND (CAST(:user_id AS text) IS NULL OR user_id = :user_id)
              AND (CAST(:provider AS text) IS NULL OR provider = :provider)
            ORDER BY id OFFSET 0
        ) d
        CROSS JOIN LATERAL (
            SELECT s.data_source_id, s.series_type_definition_id, s.recorded_at, s.external_id
            FROM series_sample s
            LEFT JOIN sample_owner o USING (data_source_id, series_type_definition_id, recorded_at)
            WHERE s.data_source_id = d.id AND s.external_id IS DISTINCT FROM o.owner_id
            ORDER BY s.series_type_definition_id, s.recorded_at
            OFFSET 0 FOR UPDATE OF s
        ) s
    ), cleared AS (
        DELETE FROM sample_owner o USING changed c
        WHERE c.external_id IS NULL AND o.data_source_id = c.data_source_id
          AND o.series_type_definition_id = c.series_type_definition_id AND o.recorded_at = c.recorded_at
    )
    INSERT INTO sample_owner (data_source_id, series_type_definition_id, recorded_at, owner_id)
    SELECT data_source_id, series_type_definition_id, recorded_at, external_id
    FROM changed WHERE external_id IS NOT NULL
    ON CONFLICT (data_source_id, series_type_definition_id, recorded_at)
    DO UPDATE SET owner_id = excluded.owner_id WHERE sample_owner.owner_id IS DISTINCT FROM excluded.owner_id
""")


def copy_legacy_owners(connection: Connection, *, user_id: str | None = None, provider: str | None = None) -> None:
    """Reconcile old-worker inserts, reassignments and clears in the caller's transaction."""
    if user_id is None and not any(
        c["name"] == "external_id" for c in inspect(connection).get_columns("series_sample")
    ):
        return
    connection.execute(_COPY, {"user_id": user_id, "provider": provider})
