from datetime import timedelta
from typing import Any

from sqlalchemy import event
from sqlalchemy.orm import Session

from app.models import SeriesSample
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.enums import SeriesType, get_series_type_id
from tests.factories import UserFactory
from tests.repositories.test_daily_intensity_minutes import START, ZONES


def test_slice_executes_with_literal_heart_rate(db: Session) -> None:
    statements: list[str] = []

    def capture(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        statements.append(statement)

    connection = db.connection()
    event.listen(connection, "before_cursor_execute", capture)
    try:
        DataPointSeriesRepository(SeriesSample).get_daily_intensity_minutes(
            db, "", START, START + timedelta(days=4), *ZONES
        )
    finally:
        event.remove(connection, "before_cursor_execute", capture)

    assert get_series_type_id(SeriesType.heart_rate) == 1
    assert "series_sample.series_type_definition_id = 1 " in statements[-1]


def test_prepared_slice_generic_plan(db: Session) -> None:
    user = UserFactory()
    db.flush()
    repo = DataPointSeriesRepository(SeriesSample)
    for _ in range(12):
        repo.get_daily_intensity_minutes(db, user.id, START, START + timedelta(days=4), *ZONES)

    # Inspect the actual psycopg statement, even if PostgreSQL still prefers custom plans.
    connection = db.connection()
    statement = connection.exec_driver_sql(
        "SELECT statement FROM pg_prepared_statements "
        "WHERE statement LIKE 'SELECT %%avg_hr_in_minute%%series_sample.series_type_definition_id = 1 %%' "
        "AND generic_plans + custom_plans > 5"
    ).scalar_one()
    # On a small table the unique index costs almost the same, and index bloat left by rolled-back tests or
    # an autovacuum can tip the choice. Drop it for this transaction so only the covering index can serve the read.
    connection.exec_driver_sql("ALTER TABLE series_sample DROP CONSTRAINT uq_series_sample_source_type_time CASCADE")
    for scan in ("seqscan", "bitmapscan"):
        connection.exec_driver_sql(f"SET LOCAL enable_{scan} = off")
    plan = [row[0] for row in connection.exec_driver_sql("EXPLAIN (GENERIC_PLAN) " + statement)]
    assert any("Index Only Scan using ix_series_sample_heart_rate_covering" in line for line in plan), plan
