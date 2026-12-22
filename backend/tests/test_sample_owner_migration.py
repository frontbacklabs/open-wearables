import pytest
from sqlalchemy import create_engine, inspect, text

from app.repositories.legacy_sample_owners import copy_legacy_owners
from tests.test_workout_jsonb_index_migration import _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url

pytestmark = pytest.mark.timeout(90)

BASE = "c186fe1b9042"
LINKS = "f09130aa1201"
FINAL = "f09153aa1201"


def test_upgrade_copy_retry_and_missing_column(migration_database_url: str) -> None:
    url = migration_database_url
    _alembic(url, "upgrade", BASE)
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text("""INSERT INTO "user" (id) VALUES ('firebase-test')"""))
        conn.execute(text("INSERT INTO series_type_definition (id, code, unit) VALUES (1, 'fixture', 'bpm')"))
        conn.execute(
            text("""
            INSERT INTO data_source (id, user_id, provider)
            SELECT gen_random_uuid(), 'firebase-test', provider
            FROM unnest(ARRAY['coros','eight_sleep','orion_sleep','throne','apple']) provider
        """)
        )
        conn.execute(
            text("""
            INSERT INTO series_sample (data_source_id, series_type_definition_id, recorded_at, value, external_id)
            SELECT id, 1, now(), 60, provider FROM data_source
            UNION ALL SELECT id, 1, now() + interval '1 second', 61, NULL FROM data_source
        """)
        )
    _alembic(url, "upgrade", LINKS)
    owners = text("SELECT owner_id, xmin::text FROM sample_owner ORDER BY owner_id")
    with engine.begin() as conn:
        before = conn.execute(owners).all()
        assert [row.owner_id for row in before] == ["coros", "eight_sleep", "orion_sleep", "throne"]
        copy_legacy_owners(conn)
        assert conn.execute(owners).all() == before
        conn.execute(text("UPDATE series_sample SET external_id = 'new' WHERE external_id = 'throne'"))
        conn.execute(text("UPDATE series_sample SET external_id = NULL WHERE external_id = 'coros'"))
        conn.execute(
            text("""
            INSERT INTO series_sample (data_source_id, series_type_definition_id, recorded_at, value, external_id)
            SELECT id, 1, now() + interval '1 day', 62, provider || '-late' FROM data_source
        """)
        )
    _alembic(url, "upgrade", FINAL)
    with engine.begin() as conn:
        final = conn.execute(owners).all()
        assert [row.owner_id for row in final] == [
            "coros-late",
            "eight_sleep",
            "eight_sleep-late",
            "new",
            "orion_sleep",
            "orion_sleep-late",
            "throne-late",
        ]
        copy_legacy_owners(conn)
        assert conn.execute(owners).all() == final
    _alembic(url, "downgrade", LINKS)
    _alembic(url, "upgrade", FINAL)
    with engine.begin() as conn:
        assert conn.execute(owners).all() == final
    _alembic(url, "downgrade", BASE)
    assert not inspect(engine).has_table("sample_owner")
    _alembic(url, "upgrade", LINKS)
    with engine.begin() as conn:
        assert conn.scalars(owners).all() == [row.owner_id for row in final]
    _alembic(url, "downgrade", BASE)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE series_sample DROP COLUMN external_id"))
    _alembic(url, "upgrade", FINAL)
    with engine.begin() as conn:
        assert not conn.execute(owners).all()
    engine.dispose()
