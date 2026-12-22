from datetime import UTC, datetime, timedelta
from typing import Any, Never

from app.database import DbSession
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate
from app.schemas.providers.coros import Activity
from app.schemas.sync_status import SyncScope
from app.services.event_record_service import event_record_service
from app.services.providers.coros import mapping, mcp_parse
from app.services.providers.coros.client import CorosClient
from app.services.providers.templates.base_workouts import BaseWorkoutsTemplate
from app.utils.context import sync_run_var
from app.utils.dates import as_utc, parse_datetime_or_default
from app.utils.exceptions import UnsupportedProviderError
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


class CorosWorkouts(BaseWorkoutsTemplate):
    def get_workouts_from_api(self, db: DbSession, user_id: str, **kwargs: Any) -> Never:
        raise UnsupportedProviderError("coros", "direct workout listing")

    def get_workout_detail_from_api(self, db: DbSession, user_id: str, workout_id: str, **kwargs: Any) -> Never:
        raise UnsupportedProviderError("coros", "direct workout lookup")

    def get_workouts(self, db: DbSession, user_id: str, start_date: datetime, end_date: datetime) -> list[mapping.Row]:
        client = CorosClient(db, user_id, self.oauth)
        result = []
        seen: set[str] = set()
        for row in client.records("querySportRecords", start_date, end_date):
            try:
                activity = Activity.model_validate(row)
            except ValueError:
                logger.warning("Skipping incomplete COROS activity", provider="coros")
                continue
            if activity.label_id in seen:
                continue
            seen.add(activity.label_id)
            summary = client.call("queryActivitySummary", labelId=activity.label_id, sportType=activity.sport_type)
            metrics = next(mcp_parse.rows(summary), {})
            model = client.device_model("queryActivityDetail", labelId=activity.label_id, sportType=activity.sport_type)
            result.append(
                {
                    **row,
                    **{k: v for k, v in metrics.items() if v is not None},
                    **activity.model_dump(by_alias=True),
                    "_recording_model": model,
                }
            )
        return result

    def _normalize_workout(
        self, raw_workout: mapping.Row, user_id: str
    ) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
        return mapping.workout(raw_workout, user_id)

    def load_data(self, db: DbSession, user_id: str, **kwargs: Any) -> int:
        end = as_utc(parse_datetime_or_default(kwargs.get("end_date") or kwargs.get("end"), datetime.now(UTC)))
        earliest = end - timedelta(days=30)
        start = as_utc(parse_datetime_or_default(kwargs.get("start_date") or kwargs.get("start"), earliest))
        context = sync_run_var.get()
        if context and context.scope == SyncScope.LIVE:
            connection = self.connection_repo.get_by_user_and_provider(db, user_id, self.provider_name)
            start = earliest if connection and not connection.last_synced_at else min(start, end - timedelta(days=2))
        count = 0
        for row in self.get_workouts(db, user_id, max(start, earliest), end):
            try:
                record, detail = self._normalize_workout(row, user_id)
            except ValueError:
                logger.warning("Skipping invalid COROS workout", provider="coros")
                continue
            stored = event_record_service.create(db, record)
            detail.record_id = stored.id
            event_record_service.create_detail(db, detail)
            count += 1
        return count
