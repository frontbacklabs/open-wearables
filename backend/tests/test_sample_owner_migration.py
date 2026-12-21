import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, inspect, text

from app.repositories.legacy_sample_owners import copy_legacy_owners
from tests.test_workout_jsonb_index_migration import BACKEND_DIR, _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url

# Both tests start fresh interpreters and build a complete PostgreSQL schema.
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


def test_providers_without_legacy_column(
    migration_database_url: str,
    _redis_url: str,  # noqa: PT019
    tmp_path: Path,
) -> None:
    # A fresh interpreter maps the real model without the column and metadata.create_all
    # builds the corresponding schema. Never mutate a live SQLAlchemy mapper in this suite.
    shutil.copytree(BACKEND_DIR / "app", tmp_path / "app", ignore=shutil.ignore_patterns("__pycache__"))
    model = tmp_path / "app/models/series_sample.py"
    model.write_text(model.read_text().replace("    external_id: Mapped[str_100 | None]", ""))
    env = {**os.environ, "TEST_DATABASE_URL": migration_database_url, "TEST_REDIS_URL": _redis_url}
    env.pop("PYTEST_XDIST_WORKER", None)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """import sys, pytest
sys.path.insert(0, sys.argv[1])
from app.models import SeriesSample
assert not hasattr(SeriesSample, 'external_id')
sys.exit(pytest.main(sys.argv[2:]))""",
            str(tmp_path),
            "-n0",
            "-q",
            "tests/providers/mcp_common/test_sample_owners.py",
            "tests/providers/throne/test_throne_247.py",
            "tests/providers/orion_sleep/test_orion_sleep_247.py",
            "tests/providers/eight_sleep/test_eight_sleep_247.py",
            "tests/providers/coros/test_coros_247.py",
            "tests/repositories/test_sample_owners.py",
        ],
        cwd=BACKEND_DIR,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
