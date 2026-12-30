from collections.abc import Generator

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.orm import Session

from app.utils.after_commit import run_after_commit, run_after_rollback


@pytest.fixture
def session(engine: Engine) -> Generator[Session]:
    with Session(engine) as session:
        session.execute(text("SELECT 1"))
        yield session


def test_runs_once_after_the_commit(session: Session) -> None:
    calls: list[str] = []
    run_after_commit(session, lambda: calls.append("saved"))
    assert calls == []

    session.commit()
    session.execute(text("SELECT 1"))
    session.commit()

    assert calls == ["saved"]


def test_a_rollback_drops_it(session: Session) -> None:
    calls: list[str] = []
    run_after_commit(session, lambda: calls.append("lost"))
    session.rollback()

    session.execute(text("SELECT 1"))
    run_after_commit(session, lambda: calls.append("saved"))
    session.commit()

    assert calls == ["saved"]


def test_a_released_savepoint_waits_for_the_commit(session: Session) -> None:
    calls: list[str] = []
    with session.begin_nested():
        run_after_commit(session, lambda: calls.append("saved"))
    assert calls == []

    session.commit()

    assert calls == ["saved"]


def test_a_released_savepoint_is_dropped_with_the_transaction(session: Session) -> None:
    calls: list[str] = []
    with session.begin_nested():
        run_after_commit(session, lambda: calls.append("lost"))
    session.rollback()

    session.execute(text("SELECT 1"))
    session.commit()

    assert calls == []


def test_a_rolled_back_savepoint_drops_only_its_own(session: Session) -> None:
    calls: list[str] = []
    run_after_commit(session, lambda: calls.append("outer"))
    savepoint = session.begin_nested()
    run_after_commit(session, lambda: calls.append("inner"))
    savepoint.rollback()

    session.commit()

    assert calls == ["outer"]


def test_a_rollback_callback_runs_once_and_only_after_a_rollback(session: Session) -> None:
    calls: list[str] = []
    run_after_rollback(session, lambda: calls.append("committed"))
    session.commit()
    session.execute(text("SELECT 1"))
    run_after_rollback(session, lambda: calls.append("rolled back"))
    session.rollback()
    session.execute(text("SELECT 1"))
    session.rollback()

    assert calls == ["rolled back"]


def test_a_rollback_callback_of_a_released_savepoint_follows_the_transaction(session: Session) -> None:
    calls: list[str] = []
    with session.begin_nested():
        run_after_rollback(session, lambda: calls.append("undone"))
    assert calls == []

    session.rollback()

    assert calls == ["undone"]
