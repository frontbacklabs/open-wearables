import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import IntegrityError

from app.models import SeriesAggregateRepair
from tests.test_workout_jsonb_index_migration import _alembic
from tests.test_workout_jsonb_index_migration import migration_database_url as migration_database_url

pytestmark = pytest.mark.timeout(90)

BASE = "f11911bb1228"
REPAIR = "f10924aa1228"
TABLE = "series_aggregate_repair"


def test_upgrade_downgrade_upgrade(migration_database_url: str) -> None:
    url = migration_database_url
    engine = create_engine(url)

    _alembic(url, "upgrade", REPAIR)
    inspector = inspect(engine)
    model = SeriesAggregateRepair.__table__
    assert {c["name"]: c["nullable"] for c in inspector.get_columns(TABLE)} == {c.name: c.nullable for c in model.c}
    assert [i["column_names"] for i in inspector.get_indexes(TABLE)] == [["data_source_id"]]
    (foreign_key,) = inspector.get_foreign_keys(TABLE)
    assert (foreign_key["referred_table"], foreign_key["options"]) == ("data_source", {"ondelete": "CASCADE"})
    with engine.begin() as conn:
        conn.execute(text("""INSERT INTO "user" (id) VALUES ('made-up-user')"""))
        conn.execute(
            text("INSERT INTO data_source (id, user_id, provider) VALUES (gen_random_uuid(), 'made-up-user', 'oura')")
        )
    insert = """
        INSERT INTO series_aggregate_repair (id, data_source_id, series_type_definition_id, local_day, before)
        SELECT gen_random_uuid(), id, 1, '2026-03-10', CAST(:before AS jsonb) FROM data_source
    """
    with pytest.raises(IntegrityError, match="ck_series_aggregate_repair_has_copy"), engine.begin() as conn:
        conn.execute(text(insert), {"before": None})
    with engine.begin() as conn:
        conn.execute(text(insert), {"before": "{}"})
        conn.execute(text("DELETE FROM data_source"))
        assert conn.scalar(text(f"SELECT count(*) FROM {TABLE}")) == 0

    _alembic(url, "downgrade", BASE)
    assert not inspect(engine).has_table(TABLE)
    _alembic(url, "upgrade", REPAIR)
    assert inspect(engine).has_table(TABLE)
    engine.dispose()
