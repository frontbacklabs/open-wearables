"""Synthetic sessions only. Use actual commits so xmin, read-only mode and locks are real."""

import json
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from pytest_mock import MockerFixture
from sqlalchemy import Engine, delete, event, select, update
from sqlalchemy.orm import Session, sessionmaker

from app.integrations import rollup_queue
from app.integrations.redis_client import get_redis_client
from app.models import DataSource, EventRecord, EventRecordAggregate, HealthScore, SleepDetails, User, UserConnection
from app.models.series_sample import SeriesSample
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ComputedBy, EventCategory, ProviderName, SeriesType, get_series_type_id
from scripts.oura_sleep_repair import Item, SkipError
from scripts.oura_sleep_repair import __main__ as cli
from scripts.oura_sleep_repair.plan import snapshot
from scripts.oura_sleep_repair.source import Scope, Selection
from scripts.oura_sleep_repair.transaction import discover, execute, preview
from tests.factories import HealthScoreFactory, UserConnectionFactory, UserFactory
from tests.services.test_oura_whole_nights import at, sent
from tests.utils import RecordingRouter

API = "https://api.ouraring.com/v2/usercollection/"


def session(start: int, end: int) -> Item:
    item = sent(str(uuid4()), start, end)
    duration = item["time_in_bed"]
    item.update(
        deep_sleep_duration=duration // 2,
        light_sleep_duration=duration // 2,
        rem_sleep_duration=0,
        awake_time=0,
        efficiency=100,
    )
    return item


def add(db: Session, source: UUID, start: int, end: int, *, nap: bool = False, external: str | None = None) -> UUID:
    key = uuid4()
    db.add(
        EventRecord(
            id=key,
            data_source_id=source,
            category=EventCategory.SLEEP,
            source_name="Oura",
            type="sleep_session",
            external_id=external or str(uuid4()),
            zone_offset="+00:00",
            start_datetime=at(start),
            end_datetime=at(end),
            duration_seconds=(end - start) * 60,
        )
    )
    db.flush()
    stage = {"start_time": at(start).isoformat(), "end_time": at(end).isoformat(), "stage": "light"}
    db.add(SleepDetails(record_id=key, is_nap=nap, sleep_stages=[stage, stage]))
    db.flush()
    return key


@dataclass
class Case:
    db: Session
    scope: Scope
    items: list[Item]
    key: UUID
    router: RecordingRouter

    def serve(self) -> None:
        self.scope.sessions = [i["id"] for i in self.items]
        self.router.get(API + "sleep").respond(200, json={"data": self.items, "next_token": None})

    def state(self) -> str:
        with self.db.begin():
            return snapshot(self.db, self.scope, False).fingerprint()

    def repair(self, approval: Item) -> Item:
        saved = []
        execute(self.db, self.scope, approval, saved.append, None)
        return saved[0]


@pytest.fixture
def case(engine: Engine, respx_mock: RecordingRouter) -> Iterator[Case]:
    with Session(engine) as db:
        user = UserFactory.build()
        db.add(user)
        db.flush()
        connection = UserConnectionFactory.build(
            user_id=user.id, provider="oura", created_at=datetime.now(UTC) - timedelta(days=1)
        )
        db.add(connection)
        db.flush()
        source = DataSource(id=uuid4(), provider=ProviderName.OURA, user_id=user.id, user_connection_id=connection.id)
        db.add(source)
        db.flush()
        key = add(db, source.id, 0, 480)
        items = [session(0, 480)]
        scope = Scope(
            user_id=user.id,
            source_id=source.id,
            connection_id=connection.id,
            days=[at(480).date()],
            windows=[(at(0), at(480))],
            sessions=[items[0]["id"]],
        )
        respx_mock.get(API + "personal_info").respond(200, json={"id": connection.provider_user_id})
        db.commit()
        fixture = Case(db, scope, items, key, respx_mock)
        fixture.serve()
        try:
            yield fixture
        finally:
            db.rollback()
            db.execute(delete(DataSource).where(DataSource.id == scope.source_id))
            db.execute(delete(User).where(User.id == scope.user_id))
            db.commit()


def test_preview_and_exact_undo(case: Case, engine: Engine) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        add(db, scope.source_id, 510, 550, nap=True)
        add(db, scope.source_id, 1440, 1920)
        db.add(
            HealthScoreFactory.build(
                user_id=scope.user_id,
                provider=ProviderName.OURA,
                event_record_id=case.key,
                recorded_at=at(480),
                components={"synthetic": True},
            )
        )
        db.add(
            EventRecordAggregate(
                id=uuid4(),
                record_id=case.key,
                series_type_definition_id=BREATH,
                count=1,
                computed_by=ComputedBy.PROVIDER,
            )
        )
    with db.begin():
        before = snapshot(db, scope, False).images
    actions = []

    def observe(_conn: object, _cursor: object, sql: str, *args: object) -> None:
        actions.append(sql.split()[0].upper())

    event.listen(engine, "before_cursor_execute", observe)
    try:
        approved = preview(db, scope)
        assert approved == preview(db, scope)
        assert set(actions) <= {"SET", "SELECT"}
        assert not get_redis_client().exists(f"oura:sleep:{scope.user_id}")
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    assert approved["counts"] == {
        "event_record_delete": 1,
        "event_record_insert": 1,
        "event_record_update": 0,
        "sleep_details_delete": 1,
        "sleep_details_insert": 1,
        "sleep_details_update": 0,
        "health_score_delete": 1,
        "event_record_aggregate_delete": 1,
        "event_record_aggregate_insert": 0,
        "event_record_aggregate_update": 0,
    }
    receipt = case.repair(approved)
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before
    with pytest.raises(SkipError, match="changed_post_state"):
        execute(db, scope, approved, None, receipt)


def test_pair_requires_both_windows_and_preserves_score_at_surviving_end(case: Case) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        add(db, scope.source_id, 60, 420)
        for end in (420, 480):
            db.add(HealthScoreFactory.build(user_id=scope.user_id, provider=ProviderName.OURA, recorded_at=at(end)))
    with pytest.raises(SkipError, match="unlisted_record"):
        preview(db, scope)
    scope.windows.append((at(60), at(420)))
    with db.begin():
        before = snapshot(db, scope, False).images
    approved = preview(db, scope)
    assert approved["counts"]["event_record_delete"] == 2
    assert approved["counts"]["health_score_delete"] == 1
    receipt = case.repair(approved)
    with db.begin():
        assert list(db.scalars(select(HealthScore.recorded_at).where(HealthScore.user_id == scope.user_id))) == [
            at(480)
        ]
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before


def test_split_needs_full_stage_coverage_and_explicit_dates(case: Case) -> None:
    db, scope = case.db, case.scope
    case.items = [session(0, 90) | {"average_breath": 15}, session(300, 480) | {"lowest_heart_rate": 50}]
    case.serve()
    scope.windows += [(at(0), at(90)), (at(300), at(480))]
    with pytest.raises(SkipError, match="incomplete_session"):
        preview(db, scope)
    scope.days.append(at(90).date())
    with pytest.raises(SkipError, match="uncovered_stage"):
        preview(db, scope)
    with db.begin():
        samples(case)
        db.add(aggregate(case.key, HR, ComputedBy.OPEN_WEARABLES))
        db.add(aggregate(case.key, BREATH, ComputedBy.PROVIDER))
        db.execute(update(EventRecord).where(EventRecord.id == case.key).values(external_id=case.items[1]["id"]))
        db.execute(
            update(SleepDetails)
            .where(SleepDetails.record_id == case.key)
            .values(
                sleep_stages=[
                    {"stage": "light", "start_time": i["bedtime_start"], "end_time": i["bedtime_end"]}
                    for i in case.items
                ]
            )
        )
    with db.begin():
        before = snapshot(db, scope, False).images
    approved = preview(db, scope)
    assert approved["counts"]["event_record_update"] == approved["counts"]["event_record_insert"] == 1
    receipt = case.repair(approved)
    with db.begin():
        state = snapshot(db, scope, False)
        metrics = {(r.record_id, r.series_type_definition_id): r.avg for r in state.aggregates}
        first = UUID(receipt["inserted"][0])
        assert metrics == {
            (first, BREATH): 15,
            (first, HR): 60,
            (case.key, HR): 45,
            (case.key, HRV): 8,
            (case.key, RESTING): 50,
        }
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before


def test_moved_id_or_unlisted_nap_cannot_extend_scope(case: Case) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        add(db, scope.source_id, 1440, 1920, external=scope.sessions[0])
    with pytest.raises(SkipError, match="unlisted_record"):
        preview(db, scope)
    case.router.get(API + "sleep").respond(
        200, json={"data": [*case.items, sent(str(uuid4()), 500, 550, kind="sleep")], "next_token": None}
    )
    with pytest.raises(SkipError, match="unlisted_session"):
        preview(db, scope)


@pytest.mark.parametrize(
    "failure",
    [
        "empty",
        "failed_page",
        "truncated",
        "no_cursor",
        "duplicate",
        "revoked",
        "unexpected_account",
        "partial_flag",
        "totals",
        "repeated_cursor",
    ],
)
def test_partial_or_unverifiable_source(case: Case, failure: str) -> None:
    route = case.router.get(API + "sleep")
    page = {"data": case.items, "next_token": None}
    if failure == "empty":
        route.respond(200, json={"data": [], "next_token": None})
    elif failure == "failed_page":
        route.mock(side_effect=[httpx.Response(200, json={**page, "next_token": "more"}), httpx.Response(500)])
    elif failure == "truncated":
        case.items[0]["sleep_phase_5_min"] = "1"
        case.serve()
    elif failure == "no_cursor":
        route.respond(200, json={"data": case.items})
    elif failure == "partial_flag":
        route.respond(200, json={**page, "truncated": True})
    elif failure == "totals":
        case.items[0]["light_sleep_duration"] -= 1
        case.serve()
    elif failure == "repeated_cursor":
        route.respond(200, json={**page, "next_token": "more"})
    elif failure == "duplicate":
        route.respond(200, json={"data": case.items * 2, "next_token": None})
    elif failure == "revoked":
        route.respond(401)
    else:
        case.router.get(API + "personal_info").respond(200, json={"id": str(uuid4())})
    before = case.state()
    with pytest.raises(SkipError):
        preview(case.db, case.scope)
    assert case.state() == before


@pytest.mark.parametrize("field", ["version", "counts", "digest", "source", "neighbor", "detail"])
def test_stale_plan(case: Case, field: str, engine: Engine) -> None:
    approved = preview(case.db, case.scope)
    if field == "version":
        approved["version"] += 1
    elif field == "counts":
        approved["counts"]["event_record_delete"] = 0
    elif field == "digest":
        approved["digest"] = ""
    elif field == "source":
        case.items[0]["latency"] += 1
        case.serve()
    else:
        with Session(engine) as other, other.begin():
            if field == "neighbor":
                add(other, case.scope.source_id, 600, 640, nap=True)
            else:
                # Even an equal-value UPDATE invalidates the approved generation.
                other.execute(update(SleepDetails).where(SleepDetails.record_id == case.key).values(is_nap=False))
    before = case.state()
    with pytest.raises(SkipError, match="stale_plan"):
        case.repair(approved)
    assert case.state() == before


@pytest.mark.parametrize("failure", ["lost_lock", "rollup_lock", "backup", "insert", "aggregate"])
def test_failure_rolls_back(case: Case, mocker: MockerFixture, failure: str, engine: Engine) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        samples(case)
        db.add(aggregate(case.key, HR, ComputedBy.OPEN_WEARABLES))
    case.items[0]["average_breath"] = 15
    case.serve()
    approved = preview(db, scope)
    before = case.state()

    def persist(_receipt: Item) -> None:
        if failure == "rollup_lock":
            get_redis_client().delete(rollup_queue.LOCK_KEY)
        if failure == "backup":
            raise OSError
        if failure == "lost_lock":
            get_redis_client().delete(f"oura:sleep:{scope.user_id}")

    def fail_insert(_conn: object, _cursor: object, sql: str, *args: object) -> None:
        if failure == "aggregate" and sql.startswith("INSERT INTO event_record_aggregate"):
            raise OSError
        if failure == "insert" and sql.startswith("INSERT INTO sleep_details"):
            raise OSError

    event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises((TimeoutError, OSError)):
            execute(db, scope, approved, persist, None)
    finally:
        event.remove(engine, "before_cursor_execute", fail_insert)
    assert case.state() == before


@pytest.mark.parametrize("change", ["revoke", "erase", "edit", "score", "provider"])
def test_undo_refuses_changes(case: Case, change: str, engine: Engine) -> None:
    db, scope = case.db, case.scope
    approved = preview(db, scope)
    receipt = case.repair(approved)
    with Session(engine) as other, other.begin():
        if change == "revoke":
            other.execute(
                update(UserConnection)
                .where(UserConnection.id == scope.connection_id)
                .values(status=ConnectionStatus.REVOKED)
            )
        elif change == "erase":
            other.execute(delete(DataSource).where(DataSource.id == scope.source_id))
        elif change == "edit":
            other.execute(
                update(SleepDetails).where(SleepDetails.record_id == UUID(receipt["inserted"][0])).values(is_nap=True)
            )
        elif change == "score":
            other.add(HealthScoreFactory.build(user_id=scope.user_id, provider=ProviderName.OURA, recorded_at=at(480)))
        else:
            case.items[0]["latency"] += 1
            case.serve()
    with pytest.raises(SkipError):
        execute(db, scope, approved, None, receipt)
    with db.begin():
        assert db.get(EventRecord, case.key) is None


def test_cli_private_approval_and_authenticated_receipt(
    case: Case,
    engine: Engine,
    tmp_path: Path,
    mocker: MockerFixture,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mocker.patch("app.database.SessionLocal", sessionmaker(engine))
    monkeypatch.setenv("OW_REPAIR_DIR", str(tmp_path))
    monkeypatch.setenv("OW_REPAIR_KEY", Fernet.generate_key().decode())
    path = tmp_path / "request.json"
    path.write_text(json.dumps({"scope": case.scope.model_dump(mode="json")}))
    path.chmod(0o600)

    def run(*args: str, ok: bool = True) -> Item:
        monkeypatch.setattr(sys, "argv", ["repair", *args])
        assert cli.main() == (0 if ok else 1)
        captured = capsys.readouterr()
        assert not captured.err
        assert all(value not in captured.out for value in (case.scope.user_id, case.scope.sessions[0], "bedtime_start"))
        return json.loads(captured.out)

    approved = run()
    assert run("--dry-run") == approved
    assert list(tmp_path.iterdir()) == [path]
    run("--apply", ok=False)
    path.write_text(json.dumps({"scope": case.scope.model_dump(mode="json"), "approval": approved}))
    with monkeypatch.context() as environment:
        environment.delenv("OW_REPAIR_KEY")
        assert run("--apply", ok=False)["reason"] == "invalid_recovery_key"
    run("--apply")
    artifact = tmp_path / cli.BACKUP
    assert artifact.stat().st_mode & 0o777 == 0o600
    data = artifact.read_bytes()
    assert b"sleep_stages" not in data
    assert str(case.key).encode() not in data
    artifact.write_bytes(data[:20] + b"!" + data[21:])
    assert run("--undo", ok=False)["reason"] == "invalid_receipt"
    artifact.write_bytes(data)
    run("--undo")
    path.chmod(0o644)
    run(ok=False)
    run(case.scope.user_id, ok=False)


def test_overlapping_source_sessions_count_time_once(case: Case) -> None:
    db, scope = case.db, case.scope
    case.items = [session(0, 300), session(240, 480)]
    case.serve()
    approved = preview(db, scope)
    case.repair(approved)
    with db.begin():
        state = snapshot(db, scope, False)
        (detail,) = state.details.values()
        assert detail.sleep_total_duration_minutes == 480
        assert (
            sum(
                (datetime.fromisoformat(s["end_time"]) - datetime.fromisoformat(s["start_time"])).total_seconds()
                for s in detail.sleep_stages or []
            )
            == 480 * 60
        )


def test_separate_nights_cannot_join_one_approval(case: Case) -> None:
    with case.db.begin():
        add(case.db, case.scope.source_id, 1440, 1920)
    case.items.append(session(1440, 1920))
    case.scope.days.append(at(1920).date())
    case.scope.windows.append((at(1440), at(1920)))
    case.serve()
    with pytest.raises(SkipError, match="separate_nights"):
        preview(case.db, case.scope)


def test_concurrent_edit_while_fetching(case: Case, engine: Engine) -> None:
    approved = preview(case.db, case.scope)

    def change(request: httpx.Request) -> httpx.Response:
        assert get_redis_client().exists(f"oura:sleep:{case.scope.user_id}")
        assert request.url.params["start_date"] == case.scope.start.date().isoformat()
        assert request.url.params["end_date"].startswith(case.scope.end.date().isoformat())
        with Session(engine) as other, other.begin():
            other.execute(
                update(SleepDetails).where(SleepDetails.record_id == case.key).values(sleep_latency_seconds=1)
            )
        return httpx.Response(200, json={"data": case.items, "next_token": None})

    case.router.get(API + "sleep").mock(side_effect=change)
    with pytest.raises(SkipError, match="stale_plan"):
        case.repair(approved)


@pytest.mark.parametrize("mode", ["expired", "revoked", "detached", "unlinked"])
def test_no_fetch_or_token_writes_for_inactive_grant(case: Case, mode: str) -> None:
    db, scope = case.db, case.scope
    approved = preview(db, scope)
    with db.begin():
        if mode == "unlinked":
            db.execute(
                update(DataSource)
                .where(DataSource.id == scope.source_id)
                .values(user_connection_id=None, source="oura")
            )
        elif mode == "detached":
            db.execute(
                update(DataSource).where(DataSource.id == scope.source_id).values(user_id=None, user_connection_id=None)
            )
        else:
            values = (
                {"status": ConnectionStatus.REVOKED} if mode == "revoked" else {"token_expires_at": datetime.now(UTC)}
            )
            db.execute(update(UserConnection).where(UserConnection.id == scope.connection_id).values(**values))
    calls = len(case.router.calls)
    with pytest.raises(SkipError):
        preview(db, scope)
    with pytest.raises(SkipError):
        case.repair(approved)
    assert len(case.router.calls) == calls


def test_old_id_reappears_outside_guard_window(case: Case) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        old = db.scalar(select(EventRecord.external_id).where(EventRecord.id == case.key))
    approved = preview(db, scope)
    receipt = case.repair(approved)
    with db.begin():
        add(db, scope.source_id, 14400, 14880, external=old)
    before = case.state()
    with pytest.raises(SkipError, match="changed_post_state"):
        execute(db, scope, approved, None, receipt)
    assert case.state() == before


def test_undo_lock_loss_rolls_back(case: Case, engine: Engine) -> None:
    db, scope = case.db, case.scope
    approved = preview(db, scope)
    receipt = case.repair(approved)
    before = case.state()

    def lose_lock(_conn: object, _cursor: object, sql: str, *args: object) -> None:
        if sql.startswith("INSERT INTO sleep_details"):
            get_redis_client().delete(f"oura:sleep:{scope.user_id}")

    event.listen(engine, "before_cursor_execute", lose_lock)
    try:
        with pytest.raises(TimeoutError):
            execute(db, scope, approved, None, receipt)
    finally:
        event.remove(engine, "before_cursor_execute", lose_lock)
    assert case.state() == before


def test_detail_only_update_and_undo(case: Case) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        db.execute(update(EventRecord).where(EventRecord.id == case.key).values(external_id=scope.sessions[0]))
        before = snapshot(db, scope, False).images
    approved = preview(db, scope)
    assert sum(approved["counts"].values()) == 1
    assert approved["counts"]["sleep_details_update"] == 1
    receipt = case.repair(approved)
    with pytest.raises(SkipError, match="wrong_receipt"):
        execute(db, scope, {**approved, "version": 0}, None, receipt)
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before


HR = get_series_type_id(SeriesType.heart_rate)
HRV = get_series_type_id(SeriesType.heart_rate_variability_rmssd)
BREATH = get_series_type_id(SeriesType.respiratory_rate)
RESTING = get_series_type_id(SeriesType.resting_heart_rate)


def samples(case: Case) -> None:
    for minute, metric, value in [(0, HR, 60), (240, HR, 90), (480, HR, 45), (320, HRV, 8), (481, HRV, 10)]:
        case.db.add(
            SeriesSample(
                data_source_id=case.scope.source_id,
                recorded_at=at(minute),
                series_type_definition_id=metric,
                value=value,
            )
        )


def aggregate(key: UUID, metric: int, by: ComputedBy) -> EventRecordAggregate:
    return EventRecordAggregate(
        id=uuid4(), record_id=key, series_type_definition_id=metric, computed_by=by, avg=99, count=1
    )


@pytest.mark.parametrize("keep", [False, True])
@pytest.mark.parametrize("with_samples", [False, True])
def test_vitals_round_trip(case: Case, keep: bool, with_samples: bool) -> None:
    db, scope = case.db, case.scope
    case.items = [
        session(0, 360) | {"lowest_heart_rate": 55, "average_breath": 14},
        session(360, 480) | {"lowest_heart_rate": 50, "average_breath": 18},
    ]
    case.serve()
    scope.windows.append((at(60), at(420)))
    with db.begin():
        if keep:
            db.execute(update(EventRecord).where(EventRecord.id == case.key).values(external_id=scope.sessions[0]))
        duplicate = add(db, scope.source_id, 60, 420)
        neighbor = add(db, scope.source_id, 1440, 1920)
        db.add(aggregate(neighbor, HR, ComputedBy.OPEN_WEARABLES))
        db.add(aggregate(case.key, RESTING, ComputedBy.PROVIDER))
        db.add(aggregate(duplicate, BREATH, ComputedBy.PROVIDER))
        db.add(
            HealthScoreFactory.build(
                user_id=scope.user_id, provider=ProviderName.OURA, recorded_at=at(420), event_record_id=duplicate
            )
        )
        if with_samples:
            samples(case)
            db.add(aggregate(case.key, HR, ComputedBy.OPEN_WEARABLES))
        db.flush()
        before = snapshot(db, scope, False)
    approved = preview(db, scope)
    receipt = case.repair(approved)
    key = case.key if keep else UUID(receipt["inserted"][0])
    with db.begin():
        after = snapshot(db, scope, False)
        rows = {r.series_type_definition_id: r for r in after.aggregates if r.record_id == key}
        assert set(rows) == ({HR, HRV, BREATH, RESTING} if with_samples else {BREATH, RESTING})
        assert rows[RESTING].avg == 50
        assert rows[BREATH].avg == 15
        assert all(rows[m].computed_by == ComputedBy.PROVIDER and rows[m].count == 1 for m in (BREATH, RESTING))
        if with_samples:
            hr = rows[HR]
            assert hr.computed_by == ComputedBy.OPEN_WEARABLES
            assert (hr.sum, hr.avg, hr.min, hr.max, hr.last, hr.count) == (None, 65, 45, 90, 45, 3)
            assert rows[HRV].avg == 8
            assert rows[HRV].count == 1
        assert not after.scores
        untouched = next(r for r in after.aggregates if r.record_id == neighbor)
        name = "event_record_aggregate"
        assert after.versions[name][str(untouched.id)] == before.versions[name][str(untouched.id)]
    counts = approved["counts"]
    updates = (1 + int(with_samples)) if keep else 0
    assert counts["event_record_aggregate_update"] == updates
    assert counts["event_record_aggregate_insert"] == len(rows) - updates
    assert counts["event_record_aggregate_delete"] == 2 + int(with_samples) - updates
    assert not any(preview(db, scope)["counts"].values())
    execute(db, scope, approved, None, receipt)
    with db.begin():
        assert snapshot(db, scope, False).images == before.images


@pytest.mark.parametrize("when", ["apply", "undo", "aggregate"])
def test_vitals_concurrent_edit(case: Case, when: str) -> None:
    db, scope = case.db, case.scope
    with db.begin():
        samples(case)
    approved = preview(db, scope)
    receipt = None if when == "apply" else case.repair(approved)
    with db.begin():
        if when == "aggregate":
            assert receipt
            db.execute(
                update(EventRecordAggregate)
                .where(EventRecordAggregate.record_id == UUID(receipt["inserted"][0]))
                .values(count=10)
            )
        else:
            # Even identical replacement values carry a new row version.
            db.execute(
                update(SeriesSample)
                .where(SeriesSample.data_source_id == scope.source_id)
                .values(value=SeriesSample.value)
            )
    before = case.state()
    with pytest.raises(SkipError):
        execute(db, scope, approved, None if receipt else lambda _: None, receipt)
    assert case.state() == before


@pytest.mark.parametrize("reason", ["retention", "missing_samples", "unsupported_provider"])
def test_vitals_missing_coverage(case: Case, mocker: MockerFixture, reason: str) -> None:
    with case.db.begin():
        if reason == "retention":
            mocker.patch.object(rollup_queue, "source_deleted_before", return_value=at(480).date())
        elif reason == "missing_samples":
            case.db.add(aggregate(case.key, HR, ComputedBy.OPEN_WEARABLES))
        else:
            case.db.add(aggregate(case.key, get_series_type_id(SeriesType.active_energy), ComputedBy.PROVIDER))
    before = case.state()
    with pytest.raises(SkipError, match="aggregate_coverage"):
        preview(case.db, case.scope)
    assert case.state() == before


def selection(case: Case) -> Selection:
    return Selection(**case.scope.model_dump(exclude={"windows", "sessions"}), event_id=case.key)


@pytest.mark.parametrize("kind", ["rest", "deleted", "mismatch"])
@pytest.mark.parametrize("absent", [True, False])
def test_padding_both_sides(case: Case, kind: str, absent: bool) -> None:
    padding = []
    for offset, start in [(-7, -900), (9, 1440)]:
        row = session(start, start + 120)
        zone = timezone(timedelta(hours=offset))
        row["bedtime_start"] = at(start).astimezone(zone).isoformat()
        end = at(start + 120).astimezone(zone)
        row["bedtime_end"] = end.isoformat()
        row["day"] = (end.date() - timedelta(days=int(kind == "mismatch"))).isoformat()
        if kind != "mismatch":
            row["type"] = kind
        padding.append(row)
    data = padding if absent else [*padding, *case.items]
    case.router.get(API + "sleep").respond(200, json={"data": data, "next_token": None})
    before = case.state()
    report, inventory = discover(case.db, selection(case))
    if absent:
        assert report["reason"] == "absent"
        assert inventory is None
        with pytest.raises(SkipError, match="missing_session"):
            preview(case.db, case.scope)
        assert case.state() == before
        return
    assert inventory
    assert inventory["sessions"] == case.scope.sessions
    approved = preview(case.db, case.scope)
    receipt = case.repair(approved)
    execute(case.db, case.scope, approved, None, receipt)


@pytest.mark.parametrize("kind", ["rest", "deleted", "mismatch"])
@pytest.mark.parametrize("position", ["overlap", "join", "chain", "stored_key", "absent"])
def test_padding_relevant(case: Case, kind: str, position: str) -> None:
    start = {"overlap": 420, "join": 600, "chain": 750, "stored_key": 1440, "absent": 120}[position]
    row = session(start, start + 60)
    if kind == "mismatch":
        row["day"] = (at(start + 60).astimezone(timezone(timedelta(hours=9))).date() - timedelta(days=1)).isoformat()
    else:
        row["type"] = kind
    if position == "stored_key":
        with case.db.begin():
            row["id"] = case.db.get_one(EventRecord, case.key).external_id
    # The wall clock alone puts this beyond the night. The instant still overlaps or joins.
    zone = timezone(timedelta(hours=9))
    row["bedtime_start"] = at(start).astimezone(zone).isoformat()
    row["bedtime_end"] = at(start + 60).astimezone(zone).isoformat()
    data = [row] if position == "absent" else [*case.items, row]
    if position == "chain":
        data.append(session(570, 650))
    case.router.get(API + "sleep").respond(200, json={"data": data, "next_token": None})
    with pytest.raises(SkipError):
        discover(case.db, selection(case))
    with pytest.raises(SkipError):
        preview(case.db, case.scope)


@pytest.mark.parametrize("problem", ["duplicate", "unknown", "naive", "bad_time", "listed"])
def test_padding_cannot_hide_invalid_rows(case: Case, problem: str) -> None:
    row = session(1440, 1500) | {"type": "rest"}
    if problem == "duplicate":
        row["id"] = case.scope.sessions[0]
    elif problem == "unknown":
        row["type"] = "unknown"
    elif problem == "naive":
        row["bedtime_end"] = at(1500).replace(tzinfo=None).isoformat()
    elif problem == "bad_time":
        row["bedtime_start"] = "invalid"
    else:
        case.scope.sessions.append(row["id"])
    case.router.get(API + "sleep").respond(200, json={"data": [*case.items, row], "next_token": None})
    with pytest.raises(SkipError):
        preview(case.db, case.scope)


@pytest.mark.parametrize("phase", ["apply", "undo"])
def test_padding_must_still_match_approval(case: Case, phase: str) -> None:
    db, scope = case.db, case.scope
    padding = session(1440, 1500) | {"type": "deleted"}
    route = case.router.get(API + "sleep")
    route.respond(200, json={"data": [*case.items, padding], "next_token": None})
    approved = preview(db, scope)
    receipt = case.repair(approved) if phase == "undo" else None
    before = case.state()
    moved = session(480, 540) | {"id": padding["id"], "type": "deleted"}
    route.respond(200, json={"data": [*case.items, moved], "next_token": None})
    with pytest.raises(SkipError):
        execute(db, scope, approved, None if receipt else lambda _: None, receipt)
    assert case.state() == before


def test_vitals_retention_after_preview_stops_before_mutation(case: Case, mocker: MockerFixture) -> None:
    with case.db.begin():
        samples(case)
    approved = preview(case.db, case.scope)
    before = case.state()
    mocker.patch.object(rollup_queue, "source_deleted_before", return_value=at(480).date())
    write = mocker.patch("scripts.oura_sleep_repair.transaction._write")
    with pytest.raises(SkipError, match="aggregate_coverage"):
        case.repair(approved)
    write.assert_not_called()
    assert case.state() == before
