"""Request/task context propagation via Python ContextVar.

Set trace_id_var once at the entry point (Celery task, API request handler) and
every app log line in the same execution context inherits it automatically.

sync_run_var works the same way for the run being ingested, so the shared write paths
can stamp outgoing data events with it without every provider threading it through.
"""

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar

from app.schemas.sync_status import SyncRunContext

trace_id_var: ContextVar[str | None] = ContextVar("trace_id", default=None)

sync_run_var: ContextVar[SyncRunContext | None] = ContextVar("sync_run", default=None)

# Token refreshes that failed in the current sync run, by (provider, user_id); None outside of one.
failed_refreshes_var: ContextVar[dict[tuple[str, str], Exception] | None] = ContextVar("failed_refreshes", default=None)

# Access denials can apply across data types even when the OAuth grant is valid.
denied_access_var: ContextVar[set[tuple[str, str]] | None] = ContextVar("denied_access", default=None)

# begin fork: withings-plus-required
# Defer recovery until the rest of the pull has had a chance to report a denial.
successful_workouts_var: ContextVar[set[tuple[str, str]] | None] = ContextVar("successful_workouts", default=None)
# end fork: withings-plus-required


def current_sync_payload() -> dict[str, str] | None:
    """The run being ingested, as data events carry it; None outside of one."""
    run = sync_run_var.get()
    return run.as_payload() if run else None


@contextmanager
def sync_run_context(run: SyncRunContext) -> Generator[SyncRunContext]:
    """Mark everything ingested in this block as belonging to one sync run.

    Resets on exit, so a worker reusing the thread for the next task does not inherit it.
    Also scopes token refresh failures and access denials to the run.
    """
    token = sync_run_var.set(run)
    failures_token = failed_refreshes_var.set({})
    denied_token = denied_access_var.set(set())
    # begin fork: withings-plus-required
    workouts_token = successful_workouts_var.set(set())
    # end fork: withings-plus-required
    try:
        yield run
    finally:
        # begin fork: withings-plus-required
        successful_workouts_var.reset(workouts_token)
        # end fork: withings-plus-required
        denied_access_var.reset(denied_token)
        failed_refreshes_var.reset(failures_token)
        sync_run_var.reset(token)
