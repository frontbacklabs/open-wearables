from collections.abc import Callable

from sqlalchemy import event
from sqlalchemy.orm import Session, SessionTransaction

_PENDING = "after_commit_callbacks"


def _nothing() -> None:
    pass


def run_after_commit(session: Session, callback: Callable[[], None]) -> None:
    """Call ``callback`` once the current transaction is committed, and never if it is rolled back.

    A one-time ``after_commit`` listener outlives a rollback: the next commit on the session then runs it for
    rows that were never stored. It also runs when a savepoint is released, before the real commit.
    """
    _queue(session, on_commit=callback)


def run_after_rollback(session: Session, callback: Callable[[], None]) -> None:
    """Call ``callback`` once the current transaction is rolled back, and never if it is committed."""
    _queue(session, on_rollback=callback)


def _queue(
    session: Session, on_commit: Callable[[], None] = _nothing, on_rollback: Callable[[], None] = _nothing
) -> None:
    transaction = session.get_nested_transaction() or session.get_transaction()
    session.info.setdefault(_PENDING, []).append((transaction, on_commit, on_rollback))


@event.listens_for(Session, "after_commit")
def _run(session: Session) -> None:
    if savepoint := session.get_nested_transaction():
        # Released, not committed yet: what it queued now depends on the transaction around it
        session.info[_PENDING] = [
            (savepoint.parent if transaction is savepoint else transaction, on_commit, on_rollback)
            for transaction, on_commit, on_rollback in session.info.get(_PENDING, [])
        ]
        return
    for _, on_commit, _ in session.info.pop(_PENDING, []):
        on_commit()


@event.listens_for(Session, "after_transaction_end")
def _drop(session: Session, transaction: SessionTransaction) -> None:
    """A commit has run or moved its callbacks by now: what is left was rolled back."""
    if pending := session.info.get(_PENDING):
        session.info[_PENDING] = [entry for entry in pending if entry[0] is not transaction]
        for owner, _, on_rollback in pending:
            if owner is transaction:
                on_rollback()
