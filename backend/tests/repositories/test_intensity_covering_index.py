from datetime import timedelta
from typing import Any

from sqlalchemy import event, text
from sqlalchemy.orm import Session

from app.models import SeriesSample
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.enums import SeriesType, get_series_type_id
from tests.factories import DataSourceFactory, UserFactory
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
    source = DataSourceFactory(user=user)
    db.flush()
    db.execute(
        text("""
            INSERT INTO series_sample (data_source_id, recorded_at, series_type_definition_id, value)
            SELECT :source, :start + n * interval '1 minute', CASE WHEN n % 5 = 0 THEN 1 ELSE 2 END, 120
            FROM generate_series(1, 20000) n
        """),
        {"source": source.id, "start": START},
    )
    db.execute(text("ANALYZE series_sample"))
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
    plan = connection.exec_driver_sql("EXPLAIN (GENERIC_PLAN) " + statement)
    assert any("ix_series_sample_heart_rate_covering" in row[0] for row in plan)
