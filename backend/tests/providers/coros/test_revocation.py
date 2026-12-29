from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
import respx
from fastapi.testclient import TestClient
from pydantic import SecretStr
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.constants.celery_tasks import CeleryTask
from app.integrations.celery.tasks import sweep_revoked_task
from app.models import (
    DataPointSeriesArchive,
    DataSource,
    DataTypeCoverage,
    EventRecord,
    EventRecordAggregate,
    HealthScore,
    SampleOwner,
    SeriesAggregate,
    SeriesSample,
    SeriesSampleBackup,
    SleepDetails,
    UserConnection,
    WorkoutDetails,
)
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import AggregationMethod, ComputedBy, PeriodKind, ProviderName
from app.schemas.model_crud.credentials import OAuthState, OAuthTokenResponse
from app.services.detached_source_purge import purge_detached_sources
from app.services.outgoing_webhooks.events import schedule_webhook_payload_deletion
from app.services.providers import api_client
from app.services.providers.coros.strategy import CorosStrategy
from app.services.providers.factory import ProviderFactory
from app.services.providers.mcp_common.client import MCPClient
from app.services.user_connection_service import user_connection_service
from app.utils.exceptions import (
    ProviderError,
    ProviderTokenUnavailableError,
    ReauthRequiredError,
    TokenDecryptionError,
)
from app.utils.token_encryption import encrypt_token
from tests.factories import (
    ApiKeyFactory,
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    HealthScoreFactory,
    SleepDetailsFactory,
    UserConnectionFactory,
    UserFactory,
    WorkoutDetailsFactory,
)
from tests.utils import api_key_headers
from tests.utils.provider_tokens import AFTER_ENCRYPTION, OTHER_SECRET_KEY, raw_tokens, store_raw_tokens, upgraded_ago

INTROSPECT = "https://mcpus.coros.com/oauth2/introspect"
TOKEN = "https://mcpus.coros.com/oauth2/token"
ROTATED = {"access_token": "new", "refresh_token": "rotated", "token_type": "Bearer", "expires_in": 2592000}


@pytest.fixture(autouse=True)
def configure(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "coros_client_id", "fixture")
    monkeypatch.setattr(settings, "coros_client_secret", SecretStr("mock"))
    monkeypatch.setattr(
        sweep_revoked_task, "SessionLocal", sessionmaker(bind=db.get_bind(), join_transaction_mode="create_savepoint")
    )


def seed(status: ConnectionStatus = ConnectionStatus.ACTIVE, provider: str = "coros") -> UserConnection:
    user = UserFactory()
    connection = UserConnectionFactory(
        user=user,
        provider=provider,
        status=status,
        refresh_token="original",
        oauth_client_id="fixture" if provider == "coros" else None,
    )
    DataPointSeriesFactory(data_source=DataSourceFactory(user=user, provider=provider))
    return connection


def sweep(db: Session) -> None:
    db.commit()
    sweep_revoked_task.sweep_revoked()
    purge(db)


def purge(db: Session) -> None:
    """Run the background purge: a deletion only detaches the data sources."""
    assert purge_detached_sources(db, budget_seconds=60)
    db.expire_all()


def assert_kept(db: Session, connection: UserConnection) -> None:
    db.refresh(connection)
    assert connection.status == ConnectionStatus.ACTIVE
    assert db.query(SeriesSample).count() == 1


@pytest.mark.parametrize(
    ("suffix", "status"),
    [("", ConnectionStatus.ACTIVE), ("", ConnectionStatus.REVOKED), ("/data", ConnectionStatus.ACTIVE)],
)
def test_disconnect(
    client: TestClient, db: Session, mocker: MockerFixture, suffix: str, status: ConnectionStatus
) -> None:
    user = UserFactory()
    conn = UserConnectionFactory(user=user, provider="coros", status=status, access_token=None)
    source = DataSourceFactory(user=user, provider="coros")
    sample = DataPointSeriesFactory(data_source=source)
    key = dict(data_source_id=source.id, series_type_definition_id=sample.series_type_definition_id)
    now = datetime.now(UTC)
    workout = EventRecordFactory(data_source=source)
    db.add_all(
        [
            SeriesSampleBackup(**key, id=uuid4(), recorded_at=sample.recorded_at, value=sample.value),
            EventRecordAggregate(
                id=uuid4(),
                record_id=workout.id,
                series_type_definition_id=sample.series_type_definition_id,
                avg=sample.value,
                count=1,
                computed_by=ComputedBy.PROVIDER,
            ),
            SampleOwner(**key, recorded_at=sample.recorded_at, owner_id="session"),
            DataPointSeriesArchive(
                **key,
                id=uuid4(),
                bucket_start_at=now,
                aggregation_type=AggregationMethod.AVG,
                value=sample.value,
                sample_count=1,
            ),
            SeriesAggregate(
                **key,
                id=uuid4(),
                period_kind=PeriodKind.DAY,
                period_start=now,
                period_end=now + timedelta(days=1),
                zone_offset="+00:00",
                computed_by=ComputedBy.PROVIDER,
                count=1,
                avg=sample.value,
            ),
            DataTypeCoverage(
                user_id=user.id,
                provider="coros",
                data_type="heart_rate",
                kind="series",
                coverage_start=now,
                coverage_end=now,
                last_written_at=now,
            ),
        ]
    )
    SleepDetailsFactory(event_record=EventRecordFactory(data_source=source, category="sleep", type="sleep"))
    WorkoutDetailsFactory(event_record=workout)
    HealthScoreFactory(user_id=user.id, provider="coros", data_source_id=None)
    HealthScoreFactory(user_id=user.id, provider="coros", data_source_id=source.id)
    survivors = [
        DataSourceFactory(user=user, provider="garmin"),
        DataSourceFactory(user=UserFactory(), provider="coros"),
    ]
    ids = {ds.id for ds in survivors}
    for ds in survivors:
        DataPointSeriesFactory(data_source=ds)
    mocker.patch("app.services.outgoing_webhooks.events.svix_service.is_enabled", return_value=True)
    send = mocker.patch("app.services.outgoing_webhooks.events.celery_app.send_task")
    delete = mocker.spy(user_connection_service.data_source_crud, "delete_user_provider_data")
    response = client.delete(
        f"/api/v1/users/{user.id}/connections/coros{suffix}", headers=api_key_headers(ApiKeyFactory().plain_key)
    )
    assert response.status_code == 204
    db.expire_all()
    assert conn.status == ConnectionStatus.REVOKED
    assert conn.refresh_token is None
    # Out of the user's reach at once, erased by the purge.
    assert db.query(DataSource).filter_by(user_id=user.id, provider="coros").count() == 0
    assert db.query(HealthScore).count() == db.query(DataTypeCoverage).count() == 0
    send.assert_any_call(CeleryTask.PURGE_DETACHED_SOURCES, countdown=0)
    purge(db)
    assert {ds.id for ds in db.query(DataSource)} == ids
    assert {row.data_source_id for row in db.query(SeriesSample)} == ids
    for table in (
        SleepDetails,
        WorkoutDetails,
        EventRecord,
        EventRecordAggregate,
        HealthScore,
        SampleOwner,
        SeriesAggregate,
        SeriesSampleBackup,
        DataPointSeriesArchive,
        DataTypeCoverage,
    ):
        assert db.query(table).count() == 0
    delete.assert_called_once()
    send.assert_any_call(CeleryTask.DELETE_USER_WEBHOOK_PAYLOADS, args=[user.id], countdown=900)


def test_garmin_disconnect_keeps_data(client: TestClient, db: Session) -> None:
    connection = seed(provider="garmin")
    connection.access_token = None
    db.commit()
    response = client.delete(
        f"/api/v1/users/{connection.user_id}/connections/garmin", headers=api_key_headers(ApiKeyFactory().plain_key)
    )
    assert response.status_code == 204
    assert db.query(SeriesSample).count() == 1


def test_delete_failure_surfaces_and_sweep_retries(db: Session, mocker: MockerFixture) -> None:
    conn = seed()
    failed = mocker.patch.object(
        user_connection_service.data_source_crud, "delete_user_provider_data", side_effect=RuntimeError
    )
    with pytest.raises(RuntimeError):
        user_connection_service.disconnect(db, conn.user_id, "coros")
    mocker.stop(failed)
    sweep(db)
    assert db.query(SeriesSample).count() == 0


def test_sweep_isolated_and_idempotent(db: Session, mocker: MockerFixture) -> None:
    seed(ConnectionStatus.REVOKED)
    seed(ConnectionStatus.REVOKED)
    repo = user_connection_service.data_source_crud
    delete = repo.delete_user_provider_data
    calls = 0

    def fail_first(session: Session, user_id: str, provider: ProviderName) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError
        return delete(session, user_id, provider)

    mocker.patch.object(repo, "delete_user_provider_data", side_effect=fail_first)
    sweep(db)
    assert db.query(SeriesSample).count() == 1
    sweep(db)
    assert db.query(SeriesSample).count() == 0
    sweep(db)
    assert calls == 3


def test_score_without_source(db: Session, mocker: MockerFixture) -> None:
    conn = UserConnectionFactory(provider="coros", status=ConnectionStatus.REVOKED)
    HealthScoreFactory(user_id=conn.user_id, provider="coros", data_source_id=None)
    schedule = mocker.patch("app.services.user_connection_service.schedule_webhook_payload_deletion")
    sweep(db)
    sweep(db)
    assert db.query(HealthScore).count() == 0
    schedule.assert_called_once_with(conn.user_id)


def test_reconnect_after_selection(db: Session, mocker: MockerFixture) -> None:
    conn = seed(ConnectionStatus.REVOKED)
    repo = user_connection_service.crud
    select_revoked = repo.revoked_users_with_data

    def reconnect(session: Session, provider: str) -> list[str]:
        selected = select_revoked(session, provider)
        session.query(UserConnection).filter_by(provider=provider).update({"status": ConnectionStatus.ACTIVE})
        session.commit()
        return selected

    mocker.patch.object(repo, "revoked_users_with_data", side_effect=reconnect)
    sweep(db)
    assert_kept(db, conn)


def test_active(db: Session, respx_mock: respx.MockRouter) -> None:
    conn = seed()
    route = respx_mock.post(INTROSPECT).respond(200, json={"active": True})
    token = respx_mock.post(TOKEN).respond(400, json={"error": "invalid_grant"})
    sweep(db)
    assert not token.called
    assert parse_qs(route.calls.last.request.content.decode()) == {
        "client_id": ["fixture"],
        "client_secret": ["mock"],
        "token": ["original"],
        "token_type_hint": ["refresh_token"],
    }
    assert_kept(db, conn)


@pytest.mark.parametrize("status", [400, 401])
def test_inactive_rejected(db: Session, respx_mock: respx.MockRouter, status: int) -> None:
    conn = seed()
    respx_mock.post(INTROSPECT).respond(200, json={"active": False})
    route = respx_mock.post(TOKEN).respond(status, json={"error": "invalid_grant"})
    sweep(db)
    assert route.call_count == 1
    assert conn.status == ConnectionStatus.REVOKED
    assert conn.access_token is conn.refresh_token is None
    assert db.query(SeriesSample).count() == 0


def test_inactive_rotates(db: Session, respx_mock: respx.MockRouter) -> None:
    conn = seed()
    respx_mock.post(INTROSPECT).respond(200, json={"active": False})
    route = respx_mock.post(TOKEN).respond(200, json=ROTATED)
    sweep(db)
    assert route.call_count == 1
    assert_kept(db, conn)
    assert conn.refresh_token == "rotated"


@pytest.mark.parametrize(
    "response",
    [
        httpx.ReadTimeout("timeout"),
        httpx.Response(500),
        httpx.Response(429),
        httpx.Response(401, json={"active": False}),
        httpx.Response(400),
        httpx.Response(200, text="html"),
        httpx.Response(200, json={}),
        httpx.Response(200, json={"active": 0}),
    ],
    ids=["timeout", "500", "429", "401", "400", "non-json", "missing", "non-boolean"],
)
def test_inconclusive(
    db: Session, respx_mock: respx.MockRouter, response: httpx.Response | httpx.ReadTimeout, mocker: MockerFixture
) -> None:
    conn = seed()
    route = respx_mock.post(INTROSPECT).mock(side_effect=[response])
    token = respx_mock.post(TOKEN).respond(400, json={"error": "invalid_grant"})
    warning = mocker.patch("app.services.providers.mcp_common.oauth.logger.warning")
    sweep(db)
    assert route.call_count == 1
    assert not token.called
    warning.assert_called_once()
    assert_kept(db, conn)


@pytest.mark.parametrize("hours", [1, 13])
def test_public(db: Session, monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter, hours: int) -> None:
    monkeypatch.setattr(settings, "coros_client_secret", None)
    conn = seed()
    conn.updated_at = datetime.now(UTC) - timedelta(hours=hours)
    conn.last_synced_at = datetime.now(UTC)
    respx_mock.post(TOKEN).respond(200, json=ROTATED)
    sweep(db)
    sweep(db)
    assert len(respx_mock.calls) == int(hours > 12)
    assert_kept(db, conn)
    assert conn.refresh_token == ("rotated" if hours > 12 else "original")


@pytest.mark.parametrize("path", ["sweep", "sync"])
@pytest.mark.parametrize(
    ("status", "body"),
    [
        (400, '{"error":"invalid_client"}'),
        (401, '{"error":"unauthorized_client"}'),
        (400, '{"error":"invalid_request"}'),
        (400, ""),
        (401, "<html>private</html>"),
        (400, "{}"),
        (401, "[]"),
    ],
    ids=["invalid_client", "unauthorized_client", "invalid_request", "empty", "html", "missing", "non-object"],
)
def test_refresh_guard(db: Session, respx_mock: respx.MockRouter, path: str, status: int, body: str) -> None:
    conn = seed()
    route = respx_mock.post(TOKEN).respond(status, text=body)
    if path == "sweep":
        respx_mock.post(INTROSPECT).respond(200, json={"active": False})
        sweep(db)
    else:
        conn.token_expires_at = datetime.now(UTC) - timedelta(seconds=1)
        db.commit()
        strategy = CorosStrategy()
        assert strategy.oauth
        with pytest.raises(ProviderError) as exc:
            api_client.get_valid_token(db, conn.user_id, "coros", strategy.connection_repo, strategy.oauth)
        assert type(exc.value) is ProviderError
        assert exc.value.upstream_body is None
        assert not exc.value.request_rejected
    assert route.call_count == 1
    assert_kept(db, conn)
    assert conn.refresh_token == "original"


def test_missing_refresh_token_is_not_revocation(db: Session) -> None:
    conn = seed()
    conn.token_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    conn.refresh_token = None
    db.commit()
    strategy = CorosStrategy()
    assert strategy.oauth
    with pytest.raises(ProviderTokenUnavailableError):
        api_client.get_valid_token(db, conn.user_id, "coros", strategy.connection_repo, strategy.oauth)
    assert_kept(db, conn)


def test_undecryptable_tokens_are_not_revocation(db: Session, respx_mock: respx.MockRouter) -> None:
    """Another SECRET_KEY is our own fault, so neither the sweep nor a sync may revoke or purge for it."""
    connection = seed()
    upgraded_ago(db, AFTER_ENCRYPTION)
    with patch.object(settings, "secret_key", OTHER_SECRET_KEY):
        foreign = encrypt_token("original")
    connection.token_expires_at = datetime.now(UTC) - timedelta(hours=1)
    db.commit()
    store_raw_tokens(db, connection.id, foreign, foreign)
    db.commit()

    sweep(db)
    oauth = CorosStrategy().oauth
    with pytest.raises(TokenDecryptionError):
        api_client.get_valid_token(db, connection.user_id, "coros", oauth.connection_repo, oauth)

    assert not respx_mock.calls
    assert_kept(db, connection)
    assert raw_tokens(db, connection.id) == (foreign, foreign)


def test_endpoint_failures_are_not_revocation(db: Session, mocker: MockerFixture) -> None:
    conn = seed()
    oauth = CorosStrategy().oauth
    assert oauth
    redis = mocker.patch.object(api_client, "get_redis_client").return_value
    redis.get.return_value = "1"
    api_client._note_auth_failure(db, conn.user_id, "coros", oauth)
    assert_kept(db, conn)


def test_stale_grant_cannot_revoke_reconnect(db: Session, respx_mock: respx.MockRouter) -> None:
    conn = seed()
    oauth = CorosStrategy().oauth
    assert oauth
    route = respx_mock.post(TOKEN).respond(400, json={"error": "invalid_grant"})
    with pytest.raises(ProviderError):
        oauth.refresh_access_token(db, conn.user_id, "stale")
    assert not route.called
    assert_kept(db, conn)


def test_rotation_during_introspection(db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture) -> None:
    conn = seed()

    def rotate(request: httpx.Request) -> httpx.Response:
        conn.refresh_token = "newer"
        db.commit()
        return httpx.Response(200, json={"active": False})

    respx_mock.post(INTROSPECT).mock(side_effect=rotate)
    refresh = mocker.spy(sweep_revoked_task, "_refresh_once_per_run")
    lock = mocker.spy(sweep_revoked_task, "_refresh_lock")
    sweep(db)
    lock.assert_called_once_with("coros", conn.user_id)
    refresh.assert_not_called()
    assert_kept(db, conn)
    assert conn.refresh_token == "newer"


def test_raw_capture_disabled(db: Session, monkeypatch: pytest.MonkeyPatch, mocker: MockerFixture) -> None:
    monkeypatch.setattr(settings, "raw_payload_storage", "s3")
    oauth = CorosStrategy().oauth
    assert oauth
    client = MCPClient(db, "fixture", oauth, frozenset({"read"}))
    client.request_id = 1
    mocker.patch.object(client, "_post", return_value={"structuredContent": {"ok": True}})
    store = mocker.patch("app.services.providers.mcp_common.client.store_raw_payload")
    assert client.call("read") == {"ok": True}
    store.assert_not_called()


@pytest.mark.parametrize("stored", [None, "previous"])
@pytest.mark.parametrize("path", ["sweep", "sync"])
def test_unbound_grant(db: Session, mocker: MockerFixture, path: str, stored: str | None) -> None:
    conn = seed()
    conn.oauth_client_id = stored
    conn.token_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    db.commit()
    tokens = conn.access_token, conn.refresh_token, conn.token_expires_at
    post = mocker.patch("httpx.post", return_value=httpx.Response(400, json={"error": "invalid_grant"}))
    if path == "sweep":
        sweep(db)
        post.assert_not_called()
    else:
        strategy = CorosStrategy()
        assert strategy.oauth
        with pytest.raises(ProviderError) as exc:
            api_client.get_valid_token(db, conn.user_id, "coros", strategy.connection_repo, strategy.oauth)
        assert type(exc.value) is ProviderError
        assert not exc.value.request_rejected
        post.assert_called_once()
    assert_kept(db, conn)
    assert (conn.access_token, conn.refresh_token, conn.token_expires_at) == tokens
    assert conn.oauth_client_id == stored


def test_registration_alert(db: Session, mocker: MockerFixture) -> None:
    for stored in (None, "old", "another"):
        seed().oauth_client_id = stored
    post = mocker.patch("httpx.post")
    warning = mocker.patch.object(sweep_revoked_task.logger, "warning")
    sweep(db)
    post.assert_not_called()
    warning.assert_called_once_with("OAuth registration mismatch", provider="coros", count=3, alert=True)


def test_refresh_binds_unknown_client(db: Session, respx_mock: respx.MockRouter) -> None:
    conn = seed()
    conn.oauth_client_id = None
    db.commit()
    oauth = CorosStrategy().oauth
    assert oauth
    token = respx_mock.post(TOKEN).respond(200, json=ROTATED)
    oauth.refresh_access_token(db, conn.user_id, "original")
    db.refresh(conn)
    assert conn.oauth_client_id == "fixture"
    assert conn.refresh_token == "rotated"
    token.respond(400, json={"error": "invalid_grant"})
    with pytest.raises(ReauthRequiredError):
        oauth.refresh_access_token(db, conn.user_id, "rotated")
    sweep(db)
    assert conn.status == ConnectionStatus.REVOKED
    assert not db.query(SeriesSample).count()


@pytest.mark.parametrize("refresh", ["replacement", None])
def test_connect_and_reauthorize(db: Session, monkeypatch: pytest.MonkeyPatch, refresh: str | None) -> None:
    user = UserFactory()
    oauth = CorosStrategy().oauth
    assert oauth
    state = OAuthState(user_id=user.id, provider="coros")
    response = OAuthTokenResponse.model_validate(ROTATED)
    oauth._save_connection(db, user.id, response, {}, state)
    conn = db.query(UserConnection).one()
    assert conn.oauth_client_id == "fixture"
    monkeypatch.setattr(settings, "coros_client_id", "next")
    response.refresh_token = refresh
    oauth._save_connection(db, user.id, response, {}, state)
    db.refresh(conn)
    assert conn.oauth_client_id == "next"
    assert conn.refresh_token == refresh


@pytest.mark.parametrize("provider", ["orion_sleep", "eight_sleep"])
def test_other_mcp_registration(
    db: Session, monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter, provider: str
) -> None:
    monkeypatch.setattr(settings, provider + "_client_id", "fixture")
    oauth = ProviderFactory().get_provider(provider).oauth
    assert oauth
    user = UserFactory()
    state = OAuthState(user_id=user.id, provider=provider)
    oauth._save_connection(db, user.id, OAuthTokenResponse.model_validate(ROTATED), {}, state)
    conn = db.query(UserConnection).one()
    assert conn.oauth_client_id is None
    route = respx_mock.post(oauth.endpoints.token_url).respond(200, json=ROTATED)
    oauth.refresh_access_token(db, user.id, "rotated")
    db.refresh(conn)
    assert conn.oauth_client_id is None
    route.respond(401, json={"error": "invalid_client"})
    with pytest.raises(ReauthRequiredError):
        oauth.refresh_access_token(db, user.id, "rotated")
    db.refresh(conn)
    assert conn.status == ConnectionStatus.REVOKED


def test_registration_private(client: TestClient, db: Session) -> None:
    conn = seed()
    db.commit()
    response = client.get(
        f"/api/v1/users/{conn.user_id}/connections", headers=api_key_headers(ApiKeyFactory().plain_key)
    )
    assert response.status_code == 200
    assert response.json()[0]["provider"] == "coros"
    assert "oauth_client_id" not in response.text
    assert "fixture" not in response.text


def test_disconnect_old_client(client: TestClient, db: Session) -> None:
    conn = seed()
    conn.oauth_client_id = "previous"
    conn.access_token = None
    db.commit()
    response = client.delete(
        f"/api/v1/users/{conn.user_id}/connections/coros", headers=api_key_headers(ApiKeyFactory().plain_key)
    )
    assert response.status_code == 204
    purge(db)
    assert not db.query(SeriesSample).count()


def test_uuid_task_argument(mocker: MockerFixture) -> None:
    mocker.patch("app.services.outgoing_webhooks.events.svix_service.is_enabled", return_value=True)
    send = mocker.patch("app.services.outgoing_webhooks.events.celery_app.send_task")
    user_id = uuid4()
    schedule_webhook_payload_deletion(user_id)
    send.assert_called_once_with(CeleryTask.DELETE_USER_WEBHOOK_PAYLOADS, args=[str(user_id)], countdown=900)
