from sqlalchemy import create_engine, inspect

from tests.test_workout_jsonb_index_migration import _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url


def test_sdk_refresh_retry_migration(migration_database_url: str) -> None:
    previous = "9e60393a5fa3"
    revision = "ef28c217a654"
    names = {"rotated_to_id", "rotation_key_hash"}
    engine = create_engine(migration_database_url)
    try:
        _alembic(migration_database_url, "upgrade", revision)
        columns = {column["name"]: column for column in inspect(engine).get_columns("refresh_token")}
        for name in names:
            assert columns[name]["nullable"]
            assert columns[name]["default"] is None
            assert str(columns[name]["type"]) == "VARCHAR(64)"

        _alembic(migration_database_url, "downgrade", previous)
        assert names.isdisjoint(column["name"] for column in inspect(engine).get_columns("refresh_token"))
    finally:
        engine.dispose()
