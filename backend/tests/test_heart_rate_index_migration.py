from importlib import import_module

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

from app.schemas.enums import SeriesType, get_series_type_id
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url

migration = import_module("migrations.versions.2026_12_22_1600-badc9520ab12_heart_rate_covering")
INDEX = "ix_series_sample_heart_rate_covering"


def test_concurrent_index_retry(migration_database_url: str) -> None:
    engine = create_engine(
        migration_database_url, connect_args={"options": "-c statement_timeout=15000 -c lock_timeout=3000"}
    )
    with engine.connect() as conn:
        conn.execute(
            text("""
            CREATE TABLE series_sample (
                data_source_id uuid, recorded_at timestamptz, value numeric,
                zone_offset varchar(10), series_type_definition_id int
            )
        """)
        )
        conn.execute(text("INSERT INTO series_sample (value) VALUES (1), (1)"))
        conn.commit()
        context = MigrationContext.configure(conn)
        with Operations.context(context), context.begin_transaction():
            with context.autocommit_block(), pytest.raises(IntegrityError):
                conn.execute(text(f"CREATE UNIQUE INDEX CONCURRENTLY {INDEX} ON series_sample (value)"))
            status = text(f"SELECT indisvalid FROM pg_index WHERE indexrelid = '{INDEX}'::regclass")
            assert conn.scalar(status) is False
            migration.upgrade()
            assert conn.scalar(status) is True
            options = text("SELECT reloptions FROM pg_class WHERE oid = 'series_sample'::regclass")
            assert conn.scalar(options) == ["autovacuum_vacuum_insert_scale_factor=0.02"]
            definition = conn.scalar(text(f"SELECT pg_get_indexdef('{INDEX}'::regclass)"))
            assert definition.endswith(
                f"WHERE (series_type_definition_id = {get_series_type_id(SeriesType.heart_rate)})"
            )
            oid = text(f"SELECT to_regclass('{INDEX}')::oid")
            original = conn.scalar(oid)
            migration.upgrade()
            assert conn.scalar(oid) == original
            assert conn.scalar(text("SHOW statement_timeout")) == "15s"
            assert conn.scalar(text("SHOW lock_timeout")) == "3s"
            migration.downgrade()
            assert conn.scalar(oid) is None
            assert conn.scalar(options) is None
            conn.execute(text(f"CREATE INDEX {INDEX} ON series_sample (value)"))
            with pytest.raises(RuntimeError, match="different definition"):
                migration.upgrade()
            assert conn.scalar(text("SHOW statement_timeout")) == "15s"
            assert conn.scalar(text("SHOW lock_timeout")) == "3s"
    engine.dispose()
