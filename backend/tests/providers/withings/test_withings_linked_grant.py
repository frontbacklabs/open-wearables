"""Profiles linked to one Withings account share its single grant.

Withings keeps only the newest grant per (app, Withings account): authorizing or refreshing it
from one profile voids the tokens every other profile linked to that account holds.
"""

from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
import respx
from pytest_mock import MockerFixture
from sqlalchemy import update
from sqlalchemy.orm import Session

from app.integrations.celery.tasks.sync_vendor_data_task import sync_vendor_data
from app.models import UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.model_crud.credentials import OAuthState, OAuthTokenResponse
from app.services.providers.api_client import get_valid_token, invalidate_cached_token
from app.services.providers.oura.strategy import OuraStrategy
from app.services.providers.withings.handlers.rpc_client import WithingsAccessDeniedError, withings_request
from app.services.providers.withings.oauth import WithingsOAuth
from app.services.providers.withings.strategy import WithingsStrategy
from app.utils.exceptions import ReauthRequiredError
from app.utils.token_encryption import ENCRYPTED_PREFIX
from tests.factories import UserConnectionFactory, UserFactory
from tests.utils.provider_tokens import AFTER_ENCRYPTION, raw_tokens, upgraded_ago

TOKEN_URL = "https://wbsapi.withings.net/v2/oauth2"
SLEEP_URL = "https://wbsapi.withings.net/v2/sleep"
WITHINGS_USER_ID = "4242"


def _oauth() -> WithingsOAuth:
    oauth = WithingsStrategy().oauth
    assert isinstance(oauth, WithingsOAuth)
    return oauth


def _ago(**delta: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(**delta)


def _from_now(**delta: float) -> datetime:
    return datetime.now(timezone.utc) + timedelta(**delta)


def _linked(**overrides: Any) -> UserConnection:
    return UserConnectionFactory(provider="withings", provider_user_id=WITHINGS_USER_ID, **overrides)


def _token_body(access_token: str, refresh_token: str) -> dict[str, Any]:
    return {
        "status": 0,
        "body": {
            "access_token": access_token,
            "token_type": "Bearer",
            "refresh_token": refresh_token,
            "expires_in": 10800,
            "userid": int(WITHINGS_USER_ID),
        },
    }


def _sent_refresh_token(call: Any) -> str:
    return httpx.QueryParams(call.request.content.decode())["refresh_token"]


def test_authorizing_the_account_from_another_profile_gives_linked_profiles_the_new_grant(db: Session) -> None:
    # Production shape: A refreshed hours ago, then the same Withings account is authorized under B.
    a = _linked(access_token="a-at", refresh_token="a-rt", updated_at=_ago(hours=3))
    revoked = _linked(
        status=ConnectionStatus.REVOKED, access_token="r-at", refresh_token="r-rt", updated_at=_ago(hours=3)
    )
    other_account = UserConnectionFactory(provider="withings", provider_user_id="9999", access_token="o-at")
    b_user = UserFactory()
    token = OAuthTokenResponse(access_token="b-at", token_type="Bearer", refresh_token="b-rt", expires_in=10800)

    _oauth()._save_connection(
        db,
        b_user.id,
        token,
        {"user_id": WITHINGS_USER_ID, "username": None},
        OAuthState(user_id=b_user.id, provider="withings"),
    )

    for connection in (a, revoked, other_account):
        db.refresh(connection)
    assert (a.access_token, a.refresh_token) == ("b-at", "b-rt")
    assert a.token_expires_at is not None
    assert a.token_expires_at > _from_now(hours=2)
    assert a.status == ConnectionStatus.ACTIVE
    # Only active connections to this Withings account get the grant.
    assert (revoked.access_token, revoked.refresh_token) == ("r-at", "r-rt")
    assert other_account.access_token == "o-at"


def test_a_callback_does_not_overwrite_a_grant_issued_after_its_exchange_started(db: Session) -> None:
    exchange_started_at = _ago(seconds=5)
    a = _linked(access_token="a-at", refresh_token="a-rt", updated_at=_ago(hours=3))
    # B's newer authorization was saved while A's exchange was still in flight.
    b = _linked(access_token="b-at", refresh_token="b-rt", updated_at=_ago(seconds=1))
    token = OAuthTokenResponse(access_token="old-at", token_type="Bearer", refresh_token="old-rt", expires_in=10800)

    _oauth()._save_connection(
        db,
        a.user_id,
        token,
        {"user_id": WITHINGS_USER_ID, "username": None},
        OAuthState(user_id=a.user_id, provider="withings"),
        exchange_started_at=exchange_started_at,
    )

    db.refresh(b)
    assert (b.access_token, b.refresh_token) == ("b-at", "b-rt")


def test_switching_to_another_withings_account_unlinks_the_profile(db: Session, respx_mock: respx.MockRouter) -> None:
    a = _linked(access_token="a-at", refresh_token="a-rt", updated_at=_ago(hours=3))
    old_sibling = _linked(access_token="a-at", refresh_token="a-rt", updated_at=_ago(hours=3))
    token = OAuthTokenResponse(access_token="x-at", token_type="Bearer", refresh_token="x-rt", expires_in=10800)

    _oauth()._save_connection(
        db,
        a.user_id,
        token,
        {"user_id": "7777", "username": None},
        OAuthState(user_id=a.user_id, provider="withings"),
    )

    db.refresh(a)
    db.refresh(old_sibling)
    assert (a.provider_user_id, a.access_token) == ("7777", "x-at")
    assert (old_sibling.access_token, old_sibling.refresh_token) == ("a-at", "a-rt")

    # A's later refreshes stay on its new account too.
    a.token_expires_at = _ago(minutes=1)
    db.commit()
    respx_mock.post(TOKEN_URL).respond(200, json=_token_body("x2-at", "x2-rt"))
    oauth = _oauth()
    assert get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth) == "x2-at"
    db.refresh(old_sibling)
    assert (old_sibling.access_token, old_sibling.refresh_token) == ("a-at", "a-rt")


def test_a_refresh_racing_an_account_switch_shares_only_with_the_old_account(
    db: Session, respx_mock: respx.MockRouter
) -> None:
    a = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1))
    old_sibling = _linked(access_token="a-at", refresh_token="a-rt", updated_at=_ago(hours=3))
    new_account = UserConnectionFactory(
        provider="withings",
        provider_user_id="7777",
        access_token="x-at",
        refresh_token="x-rt",
        updated_at=_ago(hours=3),
    )

    def switch_account_mid_refresh(request: httpx.Request) -> httpx.Response:
        # A's profile re-authorizes with account 7777 while its refresh is in flight.
        db.execute(update(UserConnection).where(UserConnection.id == a.id).values(provider_user_id="7777"))
        db.commit()
        return httpx.Response(200, json=_token_body("new-at", "new-rt"))

    respx_mock.post(TOKEN_URL).mock(side_effect=switch_account_mid_refresh)
    oauth = _oauth()

    get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth)

    db.refresh(old_sibling)
    db.refresh(new_account)
    assert (old_sibling.access_token, old_sibling.refresh_token) == ("new-at", "new-rt")
    assert (new_account.access_token, new_account.refresh_token) == ("x-at", "x-rt")


def test_a_refresh_writes_the_rotated_grant_to_linked_profiles(db: Session, respx_mock: respx.MockRouter) -> None:
    a = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1))
    b = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1))
    route = respx_mock.post(TOKEN_URL).respond(200, json=_token_body("new-at", "new-rt"))
    oauth = _oauth()

    token = get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth)

    assert token == "new-at"
    assert route.call_count == 1
    assert _sent_refresh_token(route.calls.last) == "a-rt"
    db.refresh(b)
    assert (b.access_token, b.refresh_token) == ("new-at", "new-rt")
    assert b.token_expires_at is not None
    assert b.token_expires_at > _from_now(hours=2)


def test_a_spent_refresh_token_adopts_the_linked_profiles_newer_grant(
    db: Session, respx_mock: respx.MockRouter
) -> None:
    a = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1), updated_at=_ago(hours=3))
    b = _linked(
        access_token="b-at", refresh_token="b-rt", token_expires_at=_from_now(hours=2), updated_at=_ago(minutes=10)
    )
    token_route = respx_mock.post(TOKEN_URL).respond(200, json={"status": 503, "body": {}})
    sleep_route = respx_mock.post(SLEEP_URL).respond(200, json={"status": 0, "body": {"series": []}})
    oauth = _oauth()

    body = withings_request(
        db=db,
        user_id=a.user_id,
        connection_repo=oauth.connection_repo,
        oauth=oauth,
        service_path="/v2/sleep",
        action="getsummary",
        params={},
    )

    assert body == {"series": []}
    assert token_route.call_count == 1
    assert _sent_refresh_token(token_route.calls.last) == "a-rt"
    # The request went out once, with the adopted grant.
    assert sleep_route.call_count == 1
    assert sleep_route.calls.last.request.headers["Authorization"] == "Bearer b-at"
    db.refresh(a)
    db.refresh(b)
    assert a.status == ConnectionStatus.ACTIVE
    assert (a.access_token, a.refresh_token) == ("b-at", "b-rt")
    assert (b.access_token, b.refresh_token) == ("b-at", "b-rt")


def test_a_linked_profile_adopts_the_newer_grant_once_tokens_are_encrypted(
    db: Session, respx_mock: respx.MockRouter
) -> None:
    upgraded_ago(db, AFTER_ENCRYPTION)
    a = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1), updated_at=_ago(hours=3))
    b = _linked(
        access_token="b-at", refresh_token="b-rt", token_expires_at=_from_now(hours=2), updated_at=_ago(minutes=10)
    )
    db.commit()
    assert all(value and value.startswith(ENCRYPTED_PREFIX) for c in (a, b) for value in raw_tokens(db, c.id))
    db.expire_all()
    route = respx_mock.post(TOKEN_URL).respond(200, json={"status": 503, "body": {}})
    oauth = _oauth()

    assert get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth) == "b-at"

    assert [_sent_refresh_token(call) for call in route.calls] == ["a-rt"]
    db.expire_all()
    assert a.status == ConnectionStatus.ACTIVE
    assert (a.access_token, a.refresh_token) == ("b-at", "b-rt")
    # The same grant under two ciphertexts: only a comparison of the decrypted tokens can tell.
    assert all(value and value.startswith(ENCRYPTED_PREFIX) for value in raw_tokens(db, a.id))
    assert raw_tokens(db, a.id) != raw_tokens(db, b.id)

    # A second rejection of the same grant finds nothing newer, and only then is the connection revoked.
    a.token_expires_at = _ago(minutes=1)
    db.commit()
    invalidate_cached_token(db, a.user_id, "withings")
    with pytest.raises(ReauthRequiredError):
        get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth)
    db.refresh(a)
    assert a.status == ConnectionStatus.REVOKED


def test_an_expiring_linked_grant_is_refreshed_once_and_shared(db: Session, respx_mock: respx.MockRouter) -> None:
    a = _linked(access_token="a-at", refresh_token="a-rt", token_expires_at=_ago(minutes=1), updated_at=_ago(hours=3))
    b = _linked(
        access_token="b-at", refresh_token="b-rt", token_expires_at=_from_now(minutes=1), updated_at=_ago(hours=1)
    )
    route = respx_mock.post(TOKEN_URL)
    route.side_effect = [
        httpx.Response(200, json={"status": 503, "body": {}}),
        httpx.Response(200, json=_token_body("new-at", "new-rt")),
    ]
    oauth = _oauth()

    token = get_valid_token(db, a.user_id, "withings", oauth.connection_repo, oauth)

    assert token == "new-at"
    assert [_sent_refresh_token(call) for call in route.calls] == ["a-rt", "b-rt"]
    db.refresh(a)
    db.refresh(b)
    assert a.status == ConnectionStatus.ACTIVE
    assert (a.refresh_token, b.refresh_token) == ("new-rt", "new-rt")


@pytest.mark.parametrize("denied_on_workouts", [True, False])
def test_access_denied_stops_only_the_current_pull(
    db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture, denied_on_workouts: bool
) -> None:
    module = "app.integrations.celery.tasks.sync_vendor_data_task"
    mocker.patch(f"{module}.SessionLocal").return_value.__enter__.return_value = db
    record = mocker.patch(f"{module}.try_record_data_types")
    connection = _linked(token_expires_at=_ago(minutes=1), last_synced_at=_ago(hours=1))
    token = respx_mock.post(TOKEN_URL).respond(200, json=_token_body("new-at", "new-rt"))
    if not denied_on_workouts:
        respx_mock.post("https://wbsapi.withings.net/v2/measure").respond(
            200, json={"status": 0, "body": {"series": []}}
        )
    # begin fork: withings-plus-required
    denied = respx_mock.post().respond(200, json={"status": 277, "body": {}})
    # end fork: withings-plus-required

    for attempt in (1, 2):
        result = sync_vendor_data(str(connection.user_id), providers=["withings"])
        assert token.call_count == 1
        assert denied.call_count == attempt
        assert len(respx_mock.calls) == 1 + attempt * (1 if denied_on_workouts else 2)
        db.refresh(connection)
        assert connection.status == ConnectionStatus.ACTIVE
        # begin fork: withings-plus-required
        assert connection.sync_issue == "withings_plus_required"
        if not denied_on_workouts:
            request = denied.calls.last.request
            assert request.url.path == "/measure"
            assert httpx.QueryParams(request.content.decode())["action"] == "getmeas"
        # end fork: withings-plus-required
        params = result["providers_synced"]["withings"]["params"]
        if denied_on_workouts:
            assert params["workouts"] == {"success": False, "error_code": "withings_access_denied"}
        tasks = params["data_247"]["tasks"]
        assert set(tasks) == {"measures", "activity", "sleep", "intraday_activity"}
        assert {(task["status"], task["error_code"]) for task in tasks.values()} == {
            ("failed", "withings_access_denied")
        }
        outcomes = record.call_args.args[1]
        assert {o.data_type for o in outcomes if o.error_code == "withings_access_denied"} == (
            set(tasks) | {"workouts"} if denied_on_workouts else set(tasks)
        )


def test_a_spent_grant_without_a_linked_profile_revokes_once_per_sync_run(
    db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    session_local = mocker.patch("app.integrations.celery.tasks.sync_vendor_data_task.SessionLocal", autospec=True)
    session_local.return_value.__enter__.return_value = db
    session_local.return_value.__exit__.return_value = None
    a = _linked(
        access_token="a-at",
        refresh_token="a-rt",
        token_expires_at=_ago(minutes=1),
        last_synced_at=_ago(hours=1),
    )
    token_route = respx_mock.post(TOKEN_URL).respond(200, json={"status": 503, "body": {}})

    result = sync_vendor_data(str(a.user_id), providers=["withings"])

    # Workouts plus the four 24/7 data types ask for a token; only the first reaches Withings.
    assert token_route.call_count == 1
    db.refresh(a)
    assert a.status == ConnectionStatus.REVOKED
    params = result["providers_synced"]["withings"]["params"]
    assert params["workouts"] == {"success": False, "error_code": "reauth_required"}
    tasks = params["data_247"]["tasks"]
    assert set(tasks) == {"measures", "activity", "sleep", "intraday_activity"}
    assert {task["error_code"] for task in tasks.values()} == {"reauth_required"}


def test_providers_without_a_shared_grant_leave_linked_profiles_alone(
    db: Session, respx_mock: respx.MockRouter
) -> None:
    oauth = OuraStrategy().oauth
    assert oauth is not None
    assert oauth.shares_grant_across_linked_connections is False
    a = UserConnectionFactory(
        provider="oura", provider_user_id="oura-1", refresh_token="a-rt", token_expires_at=_ago(minutes=1)
    )
    b = UserConnectionFactory(
        provider="oura", provider_user_id="oura-1", access_token="b-at", refresh_token="b-rt", updated_at=_from_now()
    )
    route = respx_mock.post("https://api.ouraring.com/oauth/token")
    route.side_effect = [
        httpx.Response(200, json={"access_token": "new-at", "token_type": "Bearer", "expires_in": 3600}),
        httpx.Response(400, json={"error": "invalid_grant"}),
    ]

    # A refresh is not shared ...
    assert get_valid_token(db, a.user_id, "oura", oauth.connection_repo, oauth) == "new-at"
    db.refresh(b)
    assert (b.access_token, b.refresh_token) == ("b-at", "b-rt")

    # ... and a rejected one revokes even though a linked profile holds a newer grant.
    a.token_expires_at = _ago(minutes=1)
    db.commit()
    invalidate_cached_token(db, a.user_id, "oura")
    with pytest.raises(ReauthRequiredError):
        get_valid_token(db, a.user_id, "oura", oauth.connection_repo, oauth)
    db.refresh(a)
    db.refresh(b)
    assert a.status == ConnectionStatus.REVOKED
    assert a.access_token == "new-at"
    assert b.status == ConnectionStatus.ACTIVE


# begin fork: withings-plus-required
def test_denial_survives_failed_pull_until_clean_pull(db: Session, respx_mock: respx.MockRouter) -> None:
    connection = _linked(token_expires_at=_from_now(hours=1))
    db.commit()
    grant_time = connection.updated_at
    data = WithingsStrategy().data_247
    assert data is not None
    route = respx_mock.post().respond(200, json={"status": 277, "body": {}})
    data.load_and_save_all(db, connection.user_id)
    db.refresh(connection)
    assert connection.sync_issue == "withings_plus_required"
    assert connection.updated_at == grant_time

    data.load_and_save_all(db, connection.user_id)
    db.refresh(connection)
    assert connection.updated_at == grant_time
    route.respond(200, json={"status": 999})
    assert data.load_and_save_all(db, connection.user_id).all_failed
    db.refresh(connection)
    assert connection.sync_issue == "withings_plus_required"

    route.respond(200, json={"status": 0, "body": {}})
    assert data.load_and_save_all(db, connection.user_id).synced
    db.refresh(connection)
    assert connection.sync_issue is None
    assert connection.updated_at == grant_time
    assert connection.status == ConnectionStatus.ACTIVE


def test_workouts_alone_can_confirm_recovery(db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture) -> None:
    module = "app.integrations.celery.tasks.sync_vendor_data_task"
    mocker.patch(f"{module}.SessionLocal").return_value.__enter__.return_value = db
    mocker.patch(f"{module}.try_record_data_types")
    connection = _linked(sync_issue="withings_plus_required", last_synced_at=_ago(hours=1))
    db.commit()
    route = respx_mock.post()
    route.side_effect = [
        httpx.Response(200, json={"status": 0, "body": {"series": []}}),
        *[httpx.Response(200, json={"status": 999}) for _ in range(4)],
    ]

    result = sync_vendor_data(connection.user_id, providers=["withings"])

    tasks = result["providers_synced"]["withings"]["params"]["data_247"]["tasks"]
    assert all(task["status"] == "failed" for task in tasks.values())
    db.refresh(connection)
    assert connection.sync_issue is None


def test_standalone_workouts_track_denial(db: Session, respx_mock: respx.MockRouter) -> None:
    connection = _linked(token_expires_at=_from_now(hours=1))
    workouts = WithingsStrategy().workouts
    assert workouts is not None
    route = respx_mock.post().respond(200, json={"status": 277, "body": {}})
    with pytest.raises(WithingsAccessDeniedError):
        workouts.load_data(db, connection.user_id)
    db.refresh(connection)
    assert connection.sync_issue == "withings_plus_required"

    route.respond(200, json={"status": 0, "body": {"series": []}})
    workouts.load_data(db, connection.user_id)
    db.refresh(connection)
    assert connection.sync_issue is None


def test_webhook_tracks_denial(db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture) -> None:
    connections = [_linked(token_expires_at=_from_now(hours=1)) for _ in range(2)]
    handler = WithingsStrategy().webhooks
    assert handler is not None
    mocker.patch.object(handler, "_live_sync_mode_allows_webhook", return_value=True)
    payload = {"userid": WITHINGS_USER_ID, "appli": 1, "startdate": 100, "enddate": 200}
    route = respx_mock.post().respond(200, json={"status": 277, "body": {}})
    with pytest.raises(WithingsAccessDeniedError):
        handler.process_payload(db, payload, "trace")
    for connection in connections:
        db.refresh(connection)
        assert connection.sync_issue == "withings_plus_required"

    route.respond(200, json={"status": 0, "body": {"measuregrps": []}})
    handler.process_payload(db, payload, "trace")
    for connection in connections:
        db.refresh(connection)
        assert connection.sync_issue is None


def test_reconnect_clears_sync_issue(db: Session) -> None:
    connection = _linked(sync_issue="withings_plus_required")
    _oauth()._save_connection(
        db,
        connection.user_id,
        OAuthTokenResponse(access_token="new-at", token_type="Bearer", refresh_token="new-rt", expires_in=10800),
        {"user_id": WITHINGS_USER_ID},
        OAuthState(user_id=connection.user_id, provider="withings"),
    )
    db.refresh(connection)
    assert connection.access_token == "new-at"
    assert connection.sync_issue is None


def test_sync_issue_commit_failure_preserves_denial_result(
    db: Session, respx_mock: respx.MockRouter, mocker: MockerFixture
) -> None:
    connection = _linked(token_expires_at=_from_now(hours=1))
    db.commit()
    data = WithingsStrategy().data_247
    assert data is not None
    respx_mock.post().respond(200, json={"status": 277, "body": {}})
    mocker.patch.object(db, "commit", side_effect=RuntimeError("write failed"))
    result = data.load_and_save_all(db, connection.user_id)
    assert result.failures["measures"] == "withings_access_denied"
    db.refresh(connection)
    assert connection.sync_issue is None


# end fork: withings-plus-required
