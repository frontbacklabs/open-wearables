import pytest
from sqlalchemy import create_engine, inspect, text

from tests.test_workout_jsonb_index_migration import _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url

pytestmark = pytest.mark.timeout(90)

BASE = "c9655a0b1123"
DETACHED = "f11006aa1225"


def test_upgrade_and_refused_downgrade(migration_database_url: str) -> None:
    url = migration_database_url
    engine = create_engine(url)

    def nullable() -> bool:
        columns = {column["name"]: column for column in inspect(engine).get_columns("data_source")}
        return columns["user_id"]["nullable"]

    _alembic(url, "upgrade", BASE)
    assert not nullable()
    with engine.begin() as conn:
        conn.execute(text("""INSERT INTO "user" (id) VALUES ('firebase-test')"""))
        conn.execute(
            text("""
                INSERT INTO data_source (id, user_id, provider)
                VALUES (gen_random_uuid(), 'firebase-test', 'oura'), (gen_random_uuid(), 'firebase-test', 'whoop')
            """)
        )
    _alembic(url, "upgrade", DETACHED)
    assert nullable()
    with engine.begin() as conn:
        # Nothing already stored is detached.
        assert conn.scalar(text("SELECT count(*) FROM data_source WHERE user_id IS NULL")) == 0
        conn.execute(text("UPDATE data_source SET user_id = NULL WHERE provider = 'oura'"))

    with pytest.raises(AssertionError, match="data_source still has detached rows"):
        _alembic(url, "downgrade", BASE)
    assert nullable()

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM data_source WHERE user_id IS NULL"))
    _alembic(url, "downgrade", BASE)
    assert not nullable()
    with engine.begin() as conn:
        assert conn.scalar(text("SELECT count(*) FROM data_source")) == 1
    _alembic(url, "upgrade", DETACHED)
    assert nullable()
    engine.dispose()
