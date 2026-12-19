# begin fork: withings-plus-required
from collections.abc import Generator
from contextlib import contextmanager

from app.database import DbSession
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.auth.connection_status import ConnectionSyncIssue
from app.utils.context import denied_access_var


def record_pull_result(
    db: DbSession, user_id: str, repo: UserConnectionRepository, *, denied: bool, succeeded: bool
) -> None:
    """Denial takes priority over partial success. Other failures cannot confirm recovery."""
    if denied:
        repo.set_sync_issue(db, user_id, "withings", ConnectionSyncIssue.WITHINGS_PLUS_REQUIRED)
    elif succeeded:
        repo.set_sync_issue(db, user_id, "withings", None)


@contextmanager
def standalone_pull(db: DbSession, user_id: str, repo: UserConnectionRepository) -> Generator[None]:
    """Track standalone workouts and webhook pulls, including denials caught by optional saves."""
    if denied_access_var.get() is not None:
        # A scheduled pull or enclosing webhook owns the final result.
        yield
        return

    denied: set[tuple[str, str]] = set()
    with denied_access_var.set(denied):
        succeeded = False
        try:
            yield
            succeeded = True
        finally:
            record_pull_result(db, user_id, repo, denied=("withings", user_id) in denied, succeeded=succeeded)


# end fork: withings-plus-required
