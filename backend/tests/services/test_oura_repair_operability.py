"""Exercise the operator boundary against actual Oura grant and sleep writers."""

import json
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import time_machine
from cryptography.fernet import Fernet
from pytest_mock import MockerFixture
from sqlalchemy import Engine, delete, event, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from app.integrations import rollup_queue
from app.integrations.redis_client import get_redis_client
from app.models import DataSource, EventRecord, SleepDetails, User, UserConnection
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import ProviderName
from app.schemas.model_crud.credentials import OAuthState
from app.services.providers.oura.data_247 import Oura247Data
from app.services.providers.oura.strategy import OuraStrategy
from scripts.oura_sleep_repair import SkipError, source, transaction
from scripts.oura_sleep_repair import __main__ as cli
from scripts.oura_sleep_repair.plan import Plan, snapshot
from scripts.oura_sleep_repair.source import Scope
from scripts.oura_sleep_repair.transaction import execute, preview
from tests.factories import UserConnectionFactory, UserFactory
from tests.services.test_oura_sleep_repair import API, Case, add, session
from tests.services.test_oura_whole_nights import at
from tests.utils import RecordingRouter


@pytest.fixture
def writer(
    engine: Engine, respx_mock: RecordingRouter, mocker: MockerFixture, request: pytest.FixtureRequest
) -> Iterator[Case]:
    strategy = OuraStrategy()
    oauth = strategy.oauth
    assert oauth is not None
    with Session(engine) as db:
        user = UserFactory.build()
        db.add(user)
        db.commit()
        uid = user.id
        mocker.patch.object(oauth, "_validate_state", return_value=(OAuthState(user_id=uid, provider="oura"), None))
        mocker.patch("app.services.providers.templates.base_oauth.on_connection_created")
        mocker.patch("app.services.event_record_service.on_sleep_created")
        respx_mock.post(oauth.endpoints.token_url).respond(
            200,
            json={
                "token_type": "Bearer",
                "access_token": str(uuid4()),
                "refresh_token": str(uuid4()),
                "expires_in": 7200,
            },
        )
        respx_mock.get(API + "personal_info").respond(200, json={"id": str(uuid4())})
        oauth.handle_callback(db, str(uuid4()), str(uuid4()))
        grant = db.scalars(select(UserConnection).where(UserConnection.user_id == uid)).one()
        linked = getattr(request, "param", False)
        if linked:
            DataSourceRepository().ensure_data_source(
                db, uid, ProviderName.OURA, user_connection_id=grant.id, source="oura"
            )
        db.commit()
        sleep = strategy.data_247
        assert isinstance(sleep, Oura247Data)
        item = session(0, 480)
        assert sleep.save_sleep_data(db, uid, sleep.normalize_sleeps([item], uid)) == 1
        source = db.scalars(select(DataSource).where(DataSource.user_id == uid)).one()
        assert source.user_connection_id == (grant.id if linked else None)
        row = db.scalars(select(EventRecord).where(EventRecord.data_source_id == source.id)).one()
        scope = Scope(
            user_id=uid,
            connection_id=grant.id,
            source_id=source.id,
            days=[at(480).date()],
            sessions=[item["id"]],
            windows=[(row.start_datetime, row.end_datetime)],
        )
        case = Case(db, scope, [item], row.id, respx_mock)
        case.serve()
        db.commit()
        try:
            yield case
        finally:
            db.rollback()
            db.execute(delete(DataSource).where(DataSource.id == scope.source_id))
            db.execute(delete(User).where(User.id == uid))
            db.commit()


@pytest.fixture
def statements(engine: Engine) -> Iterator[list[str]]:
    actions: list[str] = []

    def observe(_conn: object, _cursor: object, sql: str, *args: object) -> None:
        actions.append(sql.split()[0].upper())

    event.listen(engine, "before_cursor_execute", observe)
    try:
        yield actions
    finally:
        event.remove(engine, "before_cursor_execute", observe)


@pytest.mark.parametrize(
    "scenario",
    [
        "unchanged",
        "replacement",
        "absent",
        "partial",
        "truncated",
        "wrong_identity",
        "nap",
        "wrong_event",
        "uncovered",
        "distant_key",
        "second_record",
        "moved_key",
        "out_of_scope",
    ],
)
def test_discover_before_allowlist(
    writer: Case,
    scenario: str,
    mocker: MockerFixture,
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    statements: list[str],
) -> None:
    mocker.patch("app.database.SessionLocal", sessionmaker(engine))
    monkeypatch.setenv("OW_REPAIR_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["repair", "--discover"])
    selection = writer.scope.model_dump(mode="json", exclude={"sessions", "windows"})
    selection["event_id"] = str(uuid4() if scenario == "wrong_event" else writer.key)
    path = tmp_path / "request.json"
    path.write_text(json.dumps({"selection": selection}))
    path.chmod(0o600)
    output = tmp_path / "candidates.json"
    neighbor = session(1440, 1920)
    fresh = [session(0, 240), session(240, 480)]
    route = writer.router.get(API + "sleep")
    if scenario == "unchanged":
        writer.serve()
    elif scenario == "replacement":
        route.respond(200, json={"data": [*fresh, neighbor], "next_token": None})
    elif scenario == "absent":
        route.respond(200, json={"data": [neighbor], "next_token": None})
    elif scenario == "partial":
        route.respond(200, json={"data": fresh, "next_token": "again"})
    elif scenario == "truncated":
        route.respond(200, json={"data": [{**fresh[0], "sleep_phase_5_min": "1"}], "next_token": None})
    elif scenario == "wrong_identity":
        writer.router.get(API + "personal_info").respond(200, json={"id": str(uuid4())})
    elif scenario == "nap":
        route.respond(200, json={"data": [*fresh, {**session(490, 530), "type": "sleep"}], "next_token": None})
    elif scenario == "uncovered":
        route.respond(200, json={"data": [session(30, 480)], "next_token": None})
    elif scenario in {"distant_key", "second_record"}:
        start = 14400 if scenario == "distant_key" else 60
        with writer.db.begin():
            add(writer.db, writer.scope.source_id, start, start + 120, external=fresh[0]["id"])
        route.respond(200, json={"data": fresh, "next_token": None})
    elif scenario == "moved_key":
        route.respond(200, json={"data": [{**neighbor, "id": writer.scope.sessions[0]}], "next_token": None})
    elif scenario == "out_of_scope":
        route.respond(200, json={"data": [session(0, 90), session(90, 480)], "next_token": None})
    before = writer.state()
    statements.clear()
    calls = len(writer.router.calls)
    success = scenario in {"replacement", "unchanged", "absent"}
    status = cli.main()
    captured = capsys.readouterr()
    assert not captured.err
    result = json.loads(captured.out)
    assert status == (0 if success else 1), result["reason"]
    assert all(c.request.method == "GET" for c in writer.router.calls[calls:])
    assert set(statements) <= {"SET", "SELECT"}
    assert writer.state() == before
    assert not any(
        value in captured.out
        for value in [
            str(writer.key),
            writer.scope.user_id,
            writer.items[0]["id"],
            *[i["id"] for i in fresh],
            fresh[0]["bedtime_start"],
            "bedtime_end",
            "access_token",
        ]
    )
    if not success:
        assert result["skipped"] == 1
        assert result["reason"] not in {"invalid_mode", "invalid_input_or_operation_failed"}
        assert not output.exists()
        return
    if scenario == "absent":
        assert result["reason"] == "absent"
        assert not output.exists()
        return
    assert result["reason"] == ("unchanged" if scenario == "unchanged" else "candidate_replacement")
    assert result["unverified_provenance"] == 1
    assert set(result) == {"reason", "sessions", "nights", "unverified_provenance"}
    assert result["sessions"] == (2 if scenario == "replacement" else 1)
    assert result["nights"] == 1
    assert output.stat().st_mode & 0o777 == 0o600
    data = output.read_bytes()
    inventory = json.loads(data)
    assert set(inventory) == {"sessions", "stored", "proposed", "provenance"}
    assert inventory["provenance"] == "unverified"
    assert inventory["stored"] == inventory["proposed"] == writer.scope.model_dump(mode="json")["windows"]
    assert set(inventory["sessions"]) == (
        {i["id"] for i in fresh} if scenario == "replacement" else set(writer.scope.sessions)
    )
    assert cli.main() == 1
    assert output.read_bytes() == data
    assert path.read_text() == json.dumps({"selection": selection})


def selection_for(writer: Case) -> source.Selection:
    return source.Selection(**writer.scope.model_dump(exclude={"sessions", "windows"}), event_id=writer.key)


@pytest.fixture
def cli_request(
    writer: Case,
    engine: Engine,
    tmp_path: Path,
    mocker: MockerFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    mocker.patch("app.database.SessionLocal", sessionmaker(engine))
    monkeypatch.setenv("OW_REPAIR_DIR", str(tmp_path))
    monkeypatch.setenv("OW_REPAIR_KEY", Fernet.generate_key().decode())
    writer.items = [session(0, 480)]
    writer.serve()
    path = tmp_path / "request.json"
    request = {"scope": writer.scope.model_dump(mode="json"), "approval": preview(writer.db, writer.scope)}
    path.write_text(json.dumps(request))
    path.chmod(0o600)
    return path


@pytest.mark.parametrize("writer", [True], indirect=True)
@pytest.mark.parametrize("mode", ["--discover", "--dry-run", "--apply", "--undo"])
def test_cli_postgres_contention(
    writer: Case,
    mode: str,
    engine: Engine,
    cli_request: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if mode == "--discover":
        cli_request.write_text(json.dumps({"selection": selection_for(writer).model_dump(mode="json")}))
    if mode == "--undo":
        monkeypatch.setattr(sys, "argv", ["repair", "--apply"])
        assert cli.main() == 0
        capsys.readouterr()
    before = writer.state()
    files = {p: p.read_bytes() for p in cli_request.parent.iterdir()}
    monkeypatch.setattr(sys, "argv", ["repair", mode])
    with engine.begin() as blocker:
        if mode in ("--discover", "--dry-run"):
            # Plain SELECT waits for lock_timeout. The write modes use FOR UPDATE NOWAIT.
            blocker.execute(text("LOCK TABLE user_connection IN ACCESS EXCLUSIVE MODE"))
        else:
            blocker.execute(
                select(UserConnection.id).where(UserConnection.id == writer.scope.connection_id).with_for_update()
            )
        assert cli.main() == 1
    captured = capsys.readouterr()
    assert not captured.err
    assert json.loads(captured.out) == {"skipped": 1, "reason": "lock_or_timeout"}
    assert writer.state() == before
    assert {p: p.read_bytes() for p in cli_request.parent.iterdir()} == files


@pytest.mark.parametrize("writer", [True], indirect=True)
def test_cli_postgres_cancellation_rolls_back(
    writer: Case,
    cli_request: Path,
    mocker: MockerFixture,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "argv", ["repair", "--apply"])
    before = writer.state()
    write = transaction._write

    def cancel_after_write(db: Session, plan: Plan) -> None:
        write(db, plan)
        db.execute(text("SET LOCAL statement_timeout = '20ms'"))
        db.execute(text("SELECT pg_sleep(1)"))

    attempt = mocker.patch.object(transaction, "_write", side_effect=cancel_after_write)
    assert cli.main() == 1
    attempt.assert_called_once()
    captured = capsys.readouterr()
    assert not captured.err
    assert json.loads(captured.out) == {"skipped": 1, "reason": "lock_or_timeout"}
    assert writer.state() == before
    assert list(cli_request.parent.iterdir()) == [cli_request]


@pytest.mark.parametrize("writer", [True], indirect=True)
@pytest.mark.parametrize(
    ("attribute", "code", "reason"),
    [
        ("sqlstate", "55P03", "lock_or_timeout"),
        ("pgcode", "57014", "lock_or_timeout"),
        ("sqlstate", "23505", "invalid_input_or_operation_failed"),
        ("sqlstate", None, "invalid_input_or_operation_failed"),
        (None, None, "lock_or_timeout"),
    ],
)
def test_cli_driver_error_privacy(
    attribute: str | None,
    code: str | None,
    reason: str,
    cli_request: Path,
    mocker: MockerFixture,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "argv", ["repair"])
    error: Exception = TimeoutError()
    if attribute:
        original = Exception("55P03 57014 private driver message")
        setattr(original, attribute, code)
        error = DBAPIError("SELECT private_column", {"id": str(uuid4())}, original)
    check = mocker.patch.object(transaction, "_schema", side_effect=error)
    assert cli.main() == 1
    check.assert_called_once()
    captured = capsys.readouterr()
    assert not captured.err
    assert json.loads(captured.out) == {"skipped": 1, "reason": reason}
    assert list(cli_request.parent.iterdir()) == [cli_request]


@pytest.mark.parametrize("writer", [True], indirect=True)
def test_linked_paginated_discovery_roundtrip(writer: Case, statements: list[str]) -> None:
    db, scope = writer.db, writer.scope
    with db.begin():
        before = snapshot(db, scope, False).images
    fresh = session(0, 480)
    neighbor = session(1440, 1920)

    def page(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.params["start_date"] == scope.start.date().isoformat()
        assert request.url.params["end_date"].startswith(scope.end.date().isoformat())
        if "next_token" in request.url.params:
            return httpx.Response(200, json={"data": [fresh], "next_token": None})
        return httpx.Response(200, json={"data": [neighbor], "next_token": "more"})

    writer.router.get(API + "sleep").mock(side_effect=page)
    statements.clear()
    result, candidates = transaction.discover(db, selection_for(writer))
    assert set(statements) <= {"SELECT", "SET"}
    assert result["reason"] == "candidate_replacement"
    assert candidates is not None
    assert candidates["provenance"] == "linked"
    assert candidates["sessions"] == [fresh["id"]]
    assert candidates["stored"] == candidates["proposed"] == scope.model_dump(mode="json")["windows"]
    assert scope.sessions != candidates["sessions"]
    scope.sessions = candidates["sessions"]
    approval = preview(db, scope)
    receipt = writer.repair(approval)
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approval, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before


@pytest.mark.parametrize("conflict", ["shared", "foreign_link"])
def test_conflicting_owner(writer: Case, conflict: str, statements: list[str]) -> None:
    db, scope = writer.db, writer.scope
    approved = preview(db, scope)
    other = UserFactory.build()
    with db.begin():
        db.add(other)
        db.flush()
        other_id = other.id
        grant = UserConnectionFactory.build(user_id=other_id, provider="oura")
        if conflict == "shared":
            grant.provider_user_id = db.get_one(UserConnection, scope.connection_id).provider_user_id
        db.add(grant)
        db.flush()
        if conflict == "foreign_link":
            db.execute(update(DataSource).where(DataSource.id == scope.source_id).values(user_connection_id=grant.id))
    try:
        calls = len(writer.router.calls)
        statements.clear()
        with pytest.raises(SkipError, match="ambiguous"):
            transaction.discover(db, selection_for(writer))
        with pytest.raises(SkipError, match="ambiguous"):
            writer.repair(approved)
        assert len(writer.router.calls) == calls
        assert set(statements) <= {"SET", "SELECT"}
    finally:
        with db.begin():
            db.execute(delete(User).where(User.id == other_id))


def test_discovery_rechecks_grant_during_fetch(writer: Case, engine: Engine) -> None:
    def revoke(request: httpx.Request) -> httpx.Response:
        with Session(engine) as other:
            grant = other.get_one(UserConnection, writer.scope.connection_id)
            UserConnectionRepository().mark_as_revoked(other, grant)
        return httpx.Response(200, json={"data": writer.items, "next_token": None})

    writer.router.get(API + "sleep").mock(side_effect=revoke)
    with pytest.raises(SkipError, match="disconnected"):
        transaction.discover(writer.db, selection_for(writer))


@pytest.mark.parametrize("writer", [False, True], indirect=True)
def test_normal_writer_exact_session_roundtrip(writer: Case) -> None:
    db, scope = writer.db, writer.scope
    assert not any(preview(db, scope)["counts"].values())
    writer.items[0]["latency"] += 1
    writer.serve()
    approval = preview(db, scope)
    assert approval["counts"]["sleep_details_update"] == 1
    receipt = writer.repair(approval)
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approval, None, receipt)
    assert preview(db, scope)["counts"] == approval["counts"]


@pytest.mark.parametrize("scenario", ["changed_id", "neighbor", "moved", "reconnect", "wrong_identity"])
def test_unlinked_without_proof(writer: Case, scenario: str, statements: list[str]) -> None:
    db, scope = writer.db, writer.scope
    writer.items[0]["latency"] += 1
    writer.serve()
    approved = preview(db, scope)
    if scenario == "changed_id":
        writer.items = [session(0, 480)]
        writer.serve()
    elif scenario == "neighbor":
        writer.items = [session(0, 480), session(1440, 1920)]
        with db.begin():
            add(db, scope.source_id, 1440, 1920, external=writer.items[1]["id"])
        writer.serve()
        scope.days.append(at(1920).date())
        scope.windows.append((at(1440), at(1920)))
    elif scenario == "moved":
        writer.items = [{**session(0, 240), "id": scope.sessions[0]}, session(240, 480)]
        writer.serve()
    elif scenario == "reconnect":
        grant = db.get_one(UserConnection, scope.connection_id)
        UserConnectionRepository().mark_as_revoked(db, grant)
        UserConnectionRepository().update_connection_info(
            db, grant, str(uuid4()), str(uuid4()), 7200, grant.provider_user_id
        )
        db.rollback()
    else:
        writer.router.get(API + "personal_info").respond(200, json={"id": str(uuid4())})
    before = writer.state()
    statements.clear()
    with pytest.raises(SkipError):
        preview(db, scope)
    with pytest.raises(SkipError):
        writer.repair(approved)
    assert set(statements) <= {"SELECT", "SET"}
    assert writer.state() == before


def advance(case: Case, method: str) -> None:
    grant = case.db.get_one(UserConnection, case.scope.connection_id)
    repo = UserConnectionRepository()
    if method == "update":
        repo.update_last_synced_at(case.db, grant)
    else:
        repo.advance_last_synced_at(case.db, grant, datetime.now(UTC))
        case.db.commit()
    case.db.rollback()


@pytest.mark.parametrize("writer", [True], indirect=True)
@pytest.mark.parametrize("method", ["advance", "update"])
@pytest.mark.parametrize("phase", ["both", "undo"])
def test_cursor_only_advance(writer: Case, method: str, phase: str) -> None:
    writer.items = [session(0, 480)]
    writer.serve()
    db, scope = writer.db, writer.scope
    approved = preview(db, scope)
    if phase == "both":
        advance(writer, method)
        refreshed = preview(db, scope)
        assert approved["digest"] == refreshed["digest"]
        assert approved["cursor"] != refreshed["cursor"]
    receipt = writer.repair(approved)
    advance(writer, method)
    with db.begin():
        cursor = db.get_one(UserConnection, scope.connection_id).last_synced_at
        assert cursor is not None
        if phase == "both":
            assert cursor > datetime.fromisoformat(receipt["cursor"])
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert db.get(EventRecord, writer.key) is not None


@pytest.mark.parametrize("writer", [True], indirect=True)
@pytest.mark.parametrize("reason", ["wrong_receipt", "token_unavailable"])
def test_undo_after_token_refresh_or_expiry(writer: Case, statements: list[str], reason: str) -> None:
    writer.items = [session(0, 480)]
    writer.serve()
    db, scope = writer.db, writer.scope
    approved = preview(db, scope)
    receipt = writer.repair(approved)
    before = writer.state()
    grant = db.get_one(UserConnection, scope.connection_id)
    assert grant.token_expires_at is not None
    when = grant.token_expires_at
    if reason == "wrong_receipt":
        identity = grant.provider_user_id
        UserConnectionRepository().update_tokens(db, grant, str(uuid4()), str(uuid4()), 7200)
        assert grant.provider_user_id == identity
        when = datetime.now(UTC)
    db.rollback()
    statements.clear()
    with time_machine.travel(when, tick=False), pytest.raises(SkipError, match=f"^{reason}$"):
        execute(db, scope, approved, None, receipt)
    assert set(statements) <= {"SET", "SELECT"}
    assert writer.state() == before


def test_cursor_checkpoint_bound_to_plan(writer: Case, statements: list[str]) -> None:
    original = preview(writer.db, writer.scope)
    writer.items[0]["latency"] += 1
    writer.serve()
    approval = preview(writer.db, writer.scope)
    statements.clear()
    with pytest.raises(SkipError, match="stale_plan"):
        writer.repair({**approval, "cursor": original["cursor"]})
    assert set(statements) <= {"SET", "SELECT"}


@pytest.mark.parametrize("writer", [True], indirect=True)
@pytest.mark.parametrize("phase", ["apply", "undo"])
@pytest.mark.parametrize(
    "change",
    [
        "reconnect",
        "revoked",
        "credential",
        "refresh",
        "generation",
        "unlink",
        "client",
        "scope",
        "identity",
        "reset",
        "backward",
        "detached",
        "erase",
        "edit",
    ],
)
def test_material_change_refused(writer: Case, phase: str, change: str, statements: list[str]) -> None:
    db, scope = writer.db, writer.scope
    writer.items[0]["latency"] += 1
    writer.serve()
    advance(writer, "update")
    approved = preview(db, scope)
    receipt = writer.repair(approved) if phase == "undo" else None
    grant = db.get_one(UserConnection, scope.connection_id)
    repo = UserConnectionRepository()
    if change == "reconnect":
        repo.mark_as_revoked(db, grant)
        repo.update_connection_info(db, grant, str(uuid4()), str(uuid4()), 7200, grant.provider_user_id)
    elif change == "revoked":
        repo.mark_as_revoked(db, grant)
    elif change == "detached":
        db.execute(
            update(DataSource).where(DataSource.id == scope.source_id).values(user_id=None, user_connection_id=None)
        )
    elif change == "unlink":
        db.execute(update(DataSource).where(DataSource.id == scope.source_id).values(user_connection_id=None))
    elif change == "erase":
        db.execute(delete(DataSource).where(DataSource.id == scope.source_id))
    elif change == "edit":
        db.execute(update(SleepDetails).where(SleepDetails.record_id == writer.key).values(is_nap=False))
    else:
        values = {
            "credential": {"access_token": str(uuid4())},
            "refresh": {"refresh_token": str(uuid4())},
            "generation": {"updated_at": datetime.now(UTC)},
            "client": {"oauth_client_id": str(uuid4())},
            "scope": {"scope": str(uuid4())},
            "identity": {"provider_user_id": str(uuid4())},
            "reset": {"last_synced_at": None},
            "backward": {"last_synced_at": datetime.now(UTC) - timedelta(days=1)},
        }
        db.execute(update(UserConnection).where(UserConnection.id == scope.connection_id).values(**values[change]))
    db.commit()
    statements.clear()
    if receipt is None:
        with pytest.raises(SkipError):
            writer.repair(approved)
    else:
        with pytest.raises(SkipError):
            execute(db, scope, approved, None, receipt)
    assert set(statements) <= {"SET", "SELECT"}


@pytest.mark.parametrize("writer", [True], indirect=True)
def test_vitals_match_normal_writer_and_rollup(writer: Case) -> None:
    db, scope = writer.db, writer.scope
    sleep = source.provider()
    item = writer.items[0]
    item.update(average_breath=14.5, lowest_heart_rate=54)
    interval = {"timestamp": item["bedtime_start"], "interval": 300}
    seed = item | {"heart_rate": interval | {"items": [60, 65, 54]}, "hrv": interval | {"items": [9, None, 12]}}
    assert sleep.save_sleep_data(db, scope.user_id, sleep.normalize_sleeps([seed], scope.user_id)) == 1
    with db.begin():
        SeriesRollupRepository().roll_up(db, scope.source_id, [at(0).date(), at(480).date()])
        original = snapshot(db, scope, False)
        assert len(original.aggregates) == 4
    queue = get_redis_client()
    pending = queue.zrange(rollup_queue.DIRTY_DAYS_KEY, 0, -1, withscores=True)
    writer.items = [item | {"id": str(uuid4())}]
    writer.serve()
    approval = preview(db, scope)
    receipt = writer.repair(approval)
    with db.begin():
        after = snapshot(db, scope, False)
        assert len(after.aggregates) == 4
        # A normal session rollup should find every statistic already exact.
        assert not SeriesRollupRepository()._roll_up_sessions(db, [scope.source_id], at(0), at(480), None)
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approval, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == original.images
    assert queue.zrange(rollup_queue.DIRTY_DAYS_KEY, 0, -1, withscores=True) == pending
