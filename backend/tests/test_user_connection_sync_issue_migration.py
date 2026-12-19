# begin fork: withings-plus-required
from sqlalchemy import create_engine, inspect

from tests.test_workout_jsonb_index_migration import _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url


def test_user_connection_sync_issue_migration(migration_database_url: str) -> None:
    engine = create_engine(migration_database_url)
    try:
        _alembic(migration_database_url, "upgrade", "bdca271c5e39")
        columns = {column["name"]: column for column in inspect(engine).get_columns("user_connection")}
        issue = columns["sync_issue"]
        assert issue["nullable"]
        assert issue["default"] is None
        assert str(issue["type"]) == "VARCHAR(64)"

        _alembic(migration_database_url, "downgrade", "ef28c217a654")
        assert "sync_issue" not in {column["name"] for column in inspect(engine).get_columns("user_connection")}
    finally:
        engine.dispose()


# end fork: withings-plus-required
