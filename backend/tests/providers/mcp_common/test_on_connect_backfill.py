from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.config import settings
from app.constants.celery_tasks import CeleryTask
from app.schemas.model_crud.credentials import OAuthState
from app.services.providers.mcp_common.oauth import MCPOAuth
from tests.factories import UserConnectionFactory


@pytest.mark.parametrize("slug", ["coros", "eight_sleep", "orion_sleep"])
def test_callback_queues_a_pull_capped_at_the_provider_limit(
    slug: str, client: TestClient, db: Session, mocker: MockerFixture
) -> None:
    """The callback asks for 90 days; these providers cap history at 30."""
    user_id = UserConnectionFactory(provider=slug, last_synced_at=None).user_id
    mocker.patch.object(settings, "historical_sync_on_connect", True)
    mocker.patch.object(MCPOAuth, "peek_state", return_value=None)
    mocker.patch.object(MCPOAuth, "handle_callback", return_value=OAuthState(user_id=user_id, provider=slug))
    send_task = mocker.patch("app.services.providers.base_strategy.celery_app").send_task

    before = datetime.now(UTC)
    response = client.get(
        f"/api/v1/oauth/{slug}/callback", params={"code": "code", "state": "state"}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"].startswith("/api/v1/oauth/success")
    send_task.assert_called_once()
    assert send_task.call_args.args == (CeleryTask.SYNC_VENDOR_DATA,)
    task = send_task.call_args.kwargs["kwargs"]
    assert isinstance(task["user_id"], str)
    assert task["user_id"] == user_id
    assert task["providers"] == [slug]
    assert task["is_historical"] is True
    start, end = datetime.fromisoformat(task["start_date"]), datetime.fromisoformat(task["end_date"])
    assert end - start == timedelta(days=30)
    assert before <= end <= datetime.now(UTC)
