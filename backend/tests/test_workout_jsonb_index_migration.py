import os
import subprocess
import sys
from collections.abc import Generator
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, inspect, make_url, text
from sqlalchemy.engine.interfaces import ReflectedIndex

BACKEND_DIR = Path(__file__).resolve().parents[1]
PREVIOUS_HEAD = "3546515d4f19"
MIGRATION = "d70d3c7dabd1"
GIN_INDEX_COLUMNS = {
    "ix_workout_details_segments_gin": "segments",
    "ix_workout_details_hr_zones_gin": "hr_zones",
    "ix_workout_details_power_zones_gin": "power_zones",
}
GIN_INDEXES = set(GIN_INDEX_COLUMNS)


def _alembic(database_url: str, *args: str) -> None:
    url = make_url(database_url)
    env = {
        **os.environ,
        "DB_HOST": url.host or "localhost",
        "DB_PORT": str(url.port or 5432),
        "DB_NAME": url.database or "",
        "DB_USER": url.username or "",
        "DB_PASSWORD": url.password or "",
    }
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=BACKEND_DIR,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr + result.stdout


def _workout_indexes(database_url: str) -> dict[str, ReflectedIndex]:
    engine = create_engine(database_url)
    with engine.connect() as connection:
        indexes = {
            index["name"]: index for index in inspect(connection).get_indexes("workout_details") if index["name"]
        }
    engine.dispose()
    return indexes


def _assert_gin_indexes(database_url: str) -> None:
    indexes = _workout_indexes(database_url)
    assert indexes.keys() >= GIN_INDEXES
    for index_name, column in GIN_INDEX_COLUMNS.items():
        index = indexes[index_name]
        assert index["column_names"] == [column]
        assert index["dialect_options"]["postgresql_using"] == "gin"
        assert index["dialect_options"]["postgresql_ops"] == {column: "jsonb_path_ops"}


@pytest.fixture
def migration_database_url(_postgres_url: str) -> Generator[str, None, None]:
    base = make_url(_postgres_url)
    database = f"workout_index_migration_{uuid4().hex}"
    admin = create_engine(base, isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE "{database}"'))
    yield base.set(database=database).render_as_string(hide_password=False)
    with admin.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)'))
    admin.dispose()


def test_workout_jsonb_gin_index_migration_upgrade_downgrade_upgrade(migration_database_url: str) -> None:
    _alembic(migration_database_url, "upgrade", PREVIOUS_HEAD)
    _assert_gin_indexes(migration_database_url)

    _alembic(migration_database_url, "upgrade", MIGRATION)
    assert not GIN_INDEXES & _workout_indexes(migration_database_url).keys()

    _alembic(migration_database_url, "downgrade", PREVIOUS_HEAD)
    _assert_gin_indexes(migration_database_url)

    _alembic(migration_database_url, "upgrade", MIGRATION)
    assert not GIN_INDEXES & _workout_indexes(migration_database_url).keys()
