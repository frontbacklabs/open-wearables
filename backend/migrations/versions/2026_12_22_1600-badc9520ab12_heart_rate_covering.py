"""Cover daily intensity reads and vacuum inserted samples sooner."""

from collections.abc import Iterator
from contextlib import contextmanager

import sqlalchemy as sa
from alembic import op

revision = "badc9520ab12"
down_revision = "f09153aa1201"
branch_labels = None
depends_on = None

_INDEX = "ix_series_sample_heart_rate_covering"
_DEFINITION = (
    "USING btree (data_source_id, recorded_at) INCLUDE (value, zone_offset) WHERE (series_type_definition_id = 1)"
)


@contextmanager
def _concurrent_ddl() -> Iterator[sa.Connection]:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        statement_timeout = conn.scalar(sa.text("SHOW statement_timeout"))
        lock_timeout = conn.scalar(sa.text("SHOW lock_timeout"))
        try:
            conn.execute(sa.text("SET statement_timeout = 0"))
            # Also bounds individual waits for old transactions during concurrent builds.
            conn.execute(sa.text("SET lock_timeout = '2min'"))
            yield conn
        finally:
            conn.execute(
                sa.text(
                    "SELECT set_config('lock_timeout', :lock, false), set_config('statement_timeout', :stmt, false)"
                ),
                {"lock": lock_timeout, "stmt": statement_timeout},
            )


def upgrade() -> None:
    with _concurrent_ddl() as conn:
        existing = conn.execute(
            sa.text(
                """
                SELECT i.indisvalid, pg_get_indexdef(i.indexrelid), quote_ident(n.nspname)
                FROM pg_class t
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_class c ON c.relnamespace = t.relnamespace AND c.relname = :name
                JOIN pg_index i ON i.indexrelid = c.oid
                WHERE t.oid = 'series_sample'::regclass
                """
            ),
            {"name": _INDEX},
        ).one_or_none()
        if existing and existing.indisvalid:
            _, definition, schema = existing
            if definition != f"CREATE INDEX {_INDEX} ON {schema}.series_sample {_DEFINITION}":
                raise RuntimeError(f"{_INDEX} exists with a different definition: {definition}")
        else:
            if existing:
                op.drop_index(_INDEX, postgresql_concurrently=True)
            op.execute(f"CREATE INDEX CONCURRENTLY {_INDEX} ON series_sample {_DEFINITION}")
        op.execute("ALTER TABLE series_sample SET (autovacuum_vacuum_insert_scale_factor = 0.02)")


def downgrade() -> None:
    with _concurrent_ddl():
        op.execute("ALTER TABLE series_sample RESET (autovacuum_vacuum_insert_scale_factor)")
        op.drop_index(_INDEX, postgresql_concurrently=True, if_exists=True)
