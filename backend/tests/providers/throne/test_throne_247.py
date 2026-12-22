from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
import redis as redis_lib
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.models import DataSource, SampleOwner, SeriesAggregate, SeriesSample, User, UserConnection
from app.repositories.sample_owners import HAS_LEGACY_ID, SAMPLE_KEY
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ComputedBy, PeriodKind, SeriesType
from app.schemas.enums.series_types import get_series_type_id
from app.services.providers.sync_247_result import Sync247Result
from app.services.providers.throne.api_key import encrypt_token
from app.services.providers.throne.data_247 import LOOKBACK, ThroneSyncRetryableError
from app.services.providers.throne.strategy import ThroneStrategy
from tests.factories import DataSourceFactory, UserConnectionFactory, UserFactory
from tests.providers.throne.conftest import TEST_TOKEN, list_response, session_json, wire_strategy

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = datetime(2026, 1, 20, tzinfo=timezone.utc)


def connection_for(db: Session, user: User, token: str = TEST_TOKEN) -> UserConnection:
    return UserConnectionFactory(
        user=user,
        provider="throne",
        provider_user_id="throne-user-1",
        access_token=encrypt_token(token),
        refresh_token=None,
        status=ConnectionStatus.ACTIVE,
    )


def rows(db: Session, user_id: str) -> list[tuple[str, int, float, str]]:
    return [
        (owner, row.series_type_definition_id, float(row.value), source.source)
        for row, source, owner in (
            db.query(SeriesSample, DataSource, SampleOwner.owner_id)
            .join(SampleOwner, SAMPLE_KEY)
            .join(DataSource, SeriesSample.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, DataSource.provider == "throne")
            .all()
        )
    ]


def run_sync(db: Session, strategy: ThroneStrategy, user: User, **kwargs) -> Sync247Result:
    return strategy.data_247.load_and_save_all(
        db, user.id, start_time=START, end_time=END, is_first_sync=True, **kwargs
    )


def test_complete_session_writes_scores_counts_and_type_source(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    wire_strategy(strategy, lambda request: list_response([session_json(session_type="APP_IMAGE")]), [])

    result = run_sync(db, strategy, user)

    assert result.rows_written == 6
    written = rows(db, user.id)
    assert len(written) == 6
    assert {source for *_rest, source in written} == {"APP_IMAGE"}
    values = {type_id: value for _external, type_id, value, _source in written}
    assert values[get_series_type_id(SeriesType.throne_gut_health_score)] == 71.5
    assert values[get_series_type_id(SeriesType.throne_bowel_movement)] == 1
    assert values[get_series_type_id(SeriesType.throne_urination)] == 1


def test_null_scores_are_skipped_but_count_samples_still_emit(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    null_scores = {
        "gutHealthScore": None,
        "hydrationScore": None,
        "bathroomHabitsScore": None,
        "bristolStoolScale": None,
    }
    wire_strategy(
        strategy,
        lambda request: list_response([session_json(scores=null_scores, has_stool=False, has_urination=True)]),
        [],
    )

    run_sync(db, strategy, user)

    written = rows(db, user.id)
    assert len(written) == 2
    values = {type_id: value for _external, type_id, value, _source in written}
    assert values == {
        get_series_type_id(SeriesType.throne_bowel_movement): 0,
        get_series_type_id(SeriesType.throne_urination): 1,
    }


def test_repeated_changed_session_updates_in_place(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    state = {"gut": 50.0}

    def handler(request: httpx.Request) -> httpx.Response:
        scores = {
            "gutHealthScore": state["gut"],
            "hydrationScore": None,
            "bathroomHabitsScore": None,
            "bristolStoolScale": None,
        }
        return list_response([session_json(scores=scores, updated="2026-01-10T12:06:00")])

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    state["gut"] = 62.5
    run_sync(db, strategy, user)

    gut = get_series_type_id(SeriesType.throne_gut_health_score)
    gut_rows = [row for row in rows(db, user.id) if row[1] == gut]
    assert len(gut_rows) == 1
    assert gut_rows[0][2] == 62.5


def test_complete_reread_deletes_dropped_sessions_and_nulled_scores(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    responses = [
        [session_json("keep"), session_json("drop", start="2026-01-11T12:00:00")],
        [
            session_json(
                "keep",
                scores={
                    "gutHealthScore": None,
                    "hydrationScore": 50,
                    "bathroomHabitsScore": None,
                    "bristolStoolScale": None,
                },
            )
        ],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return list_response(responses.pop(0))

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    assert len(rows(db, user.id)) == 12
    if HAS_LEGACY_ID:
        # Cleanup must follow the link even when the mirror identifies a surviving session.
        db.query(SeriesSample).filter_by(external_id="drop").update({"external_id": "keep"})
        db.commit()
    run_sync(db, strategy, user)
    assert db.query(SeriesSample).count() == db.query(SampleOwner).count() == 3

    written = rows(db, user.id)
    assert {row[0] for row in written} == {"keep"}
    assert len(written) == 3  # hydration plus the two count flags
    assert not any(row[1] == get_series_type_id(SeriesType.throne_gut_health_score) for row in written)


def test_session_exactly_at_exclusive_window_start_is_not_deleted(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    responses = [[session_json("boundary", start=START.isoformat())], []]

    def handler(request: httpx.Request) -> httpx.Response:
        return list_response(responses.pop(0))

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    assert {row[0] for row in rows(db, user.id)} == {"boundary"}
    run_sync(db, strategy, user)

    assert {row[0] for row in rows(db, user.id)} == {"boundary"}


def test_failed_reread_deletes_nothing(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if len(calls) == 1:
            return list_response([session_json("keep")])
        return httpx.Response(500, json={"code": "INTERNAL"})

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    before = rows(db, user.id)
    with pytest.raises(ThroneSyncRetryableError):
        run_sync(db, strategy, user)
    assert rows(db, user.id) == before


def test_backfill_pages_one_at_a_time_and_restarts_once_on_bad_page_token(
    db: Session, strategy: ThroneStrategy
) -> None:
    user = UserFactory()
    connection_for(db, user)
    requests = []

    rejected = {"done": False}

    def handler(request: httpx.Request) -> httpx.Response:
        token = request.url.params.get("pageToken")
        if not token:
            return list_response([session_json("newest")], "page-2")
        if not rejected["done"]:
            rejected["done"] = True
            return httpx.Response(400, json={"code": "INVALID_ARGUMENT"})
        return list_response([session_json("oldest", start="2026-01-09T12:00:00")])

    wire_strategy(strategy, handler, requests)
    run_sync(db, strategy, user)

    assert [r.url.params.get("pageToken") for r in requests] == [None, "page-2", None, "page-2"]
    assert {row[0] for row in rows(db, user.id)} == {"newest", "oldest"}


def test_repeated_page_token_is_incomplete(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    requests = []
    wire_strategy(strategy, lambda request: list_response([], "same"), requests)

    with pytest.raises(ThroneSyncRetryableError, match="page token"):
        run_sync(db, strategy, user)

    assert len(requests) == 2


def test_incremental_start_uses_last_synced_minus_seven_day_lookback(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection = connection_for(db, user)
    connection.last_synced_at = END
    db.commit()
    requests = []
    wire_strategy(strategy, lambda request: list_response([]), requests)

    strategy.data_247.load_and_save_all(
        db, user.id, start_time=END - timedelta(days=1), end_time=END, is_first_sync=False
    )

    assert requests[0].url.params["startAfter"] == (END - LOOKBACK).isoformat().replace("+00:00", "Z")


def test_401_revokes_connection_and_nulls_token(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection = connection_for(db, user)
    wire_strategy(strategy, lambda request: httpx.Response(401, json={"code": "UNAUTHENTICATED"}), [])

    result = run_sync(db, strategy, user)

    assert result.rows_written == 0
    db.refresh(connection)
    assert connection.status == ConnectionStatus.REVOKED
    assert connection.access_token is None


def test_429_requeues_without_revoking(db: Session, strategy: ThroneStrategy, mocker: MockerFixture) -> None:
    user = UserFactory()
    connection = connection_for(db, user)
    wire_strategy(
        strategy,
        lambda request: httpx.Response(429, json={"code": "RESOURCE_EXHAUSTED"}, headers={"Retry-After": "23"}),
        [],
    )
    apply_async = mocker.patch("app.integrations.celery.tasks.sync_vendor_data.apply_async")

    with pytest.raises(ThroneSyncRetryableError):
        run_sync(db, strategy, user)

    assert apply_async.call_args.kwargs["countdown"] == 23
    db.refresh(connection)
    assert connection.status == ConnectionStatus.ACTIVE
    assert connection.access_token is not None


def test_shared_fixed_window_rate_limiter(
    monkeypatch: pytest.MonkeyPatch, redis_cleanup_client: redis_lib.Redis
) -> None:
    import app.services.providers.throne.client as client_module
    from app.services.providers.throne.client import ThroneClient

    now = [0.0]
    sleeps = []
    monkeypatch.setattr(client_module.time, "time", lambda: now[0])

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    monkeypatch.setattr(client_module.time, "sleep", sleep)
    client = ThroneClient(
        "http://test",
        2,
        redis_client=redis_cleanup_client,
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )

    for _ in range(3):
        client._acquire()

    assert len(sleeps) == 1


def test_5xx_retries_three_times_per_run(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    requests = []
    wire_strategy(strategy, lambda request: httpx.Response(500, json={"code": "INTERNAL"}), requests)

    with pytest.raises(ThroneSyncRetryableError):
        run_sync(db, strategy, user)

    assert len(requests) == 3


def test_sync_with_missing_encryption_key_skips_throne(
    db: Session, strategy: ThroneStrategy, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = UserFactory()
    connection_for(db, user)
    monkeypatch.setattr("app.config.settings.throne_token_encryption_key", None)
    requests = []
    wire_strategy(strategy, lambda request: list_response([session_json()]), requests)

    result = run_sync(db, strategy, user)

    assert result.rows_written == 0
    assert result.outcomes["sessions"].attempted is False
    assert requests == []


def test_malformed_payload_suppresses_validation_context(db: Session, strategy: ThroneStrategy) -> None:
    user = UserFactory()
    connection_for(db, user)
    wire_strategy(
        strategy,
        lambda request: list_response([{"id": "broken", "scores": {"gutHealthScore": 72.5}}]),
        [],
    )

    with pytest.raises(ThroneSyncRetryableError) as caught:
        run_sync(db, strategy, user)

    assert caught.value.__suppress_context__ is True
    assert "72.5" not in str(caught.value)


def test_unreadable_retention_watermark_is_incomplete_and_deletes_nothing(
    db: Session, strategy: ThroneStrategy, mocker: MockerFixture
) -> None:
    user = UserFactory()
    connection_for(db, user)
    responses = [[session_json("drop")], []]

    def handler(request: httpx.Request) -> httpx.Response:
        return list_response(responses.pop(0))

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    before = rows(db, user.id)
    mocker.patch(
        "app.services.providers.throne.data_247.source_deleted_before", side_effect=redis_lib.RedisError("down")
    )

    with pytest.raises(ThroneSyncRetryableError, match="watermark"):
        run_sync(db, strategy, user)

    assert rows(db, user.id) == before


def test_composite_key_stale_delete_preserves_other_providers_and_frozen_rollups(
    db: Session,
    strategy: ThroneStrategy,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    user = UserFactory()
    connection_for(db, user)
    responses = [
        [
            session_json("frozen-drop", start="2026-01-05T12:00:00"),
            session_json("fresh-drop", start="2026-01-12T12:00:00"),
        ],
        [],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return list_response(responses.pop(0))

    wire_strategy(strategy, handler, [])
    run_sync(db, strategy, user)
    assert len(rows(db, user.id)) == 12

    throne_source = db.query(DataSource).filter_by(user_id=user.id, provider="throne").one()
    other_source = DataSourceFactory(user=user, provider="oura", source="oura_api")
    gut_type_id = get_series_type_id(SeriesType.throne_gut_health_score)
    other_recorded_at = datetime(2026, 1, 12, 12, 0, tzinfo=timezone.utc)
    db.add(
        SeriesSample(
            data_source_id=other_source.id,
            series_type_definition_id=gut_type_id,
            recorded_at=other_recorded_at,
            value=Decimal("88.0"),
            **({"external_id": "fresh-drop"} if HAS_LEGACY_ID else {}),
        )
    )
    for day_num in (5, 12):
        day_start = datetime(2026, 1, day_num, tzinfo=timezone.utc)
        db.add(
            SeriesAggregate(
                id=uuid4(),
                data_source_id=throne_source.id,
                series_type_definition_id=gut_type_id,
                period_kind=PeriodKind.DAY,
                period_start=day_start,
                period_end=day_start + timedelta(days=1),
                zone_offset="+00:00",
                computed_by=ComputedBy.OPEN_WEARABLES,
                sum=Decimal("71.5"),
                avg=Decimal("71.5"),
                min=Decimal("71.5"),
                max=Decimal("71.5"),
                last=Decimal("71.5"),
                count=1,
            )
        )
    db.commit()

    monkeypatch.setattr("app.services.providers.throne.data_247._DELETE_BATCH_SIZE", 2)
    mocker.patch("app.services.providers.throne.data_247.source_deleted_before", return_value=date(2026, 1, 10))
    dirty_spy = mocker.patch("app.services.providers.throne.data_247.mark_dirty_days")

    run_sync(db, strategy, user)

    assert rows(db, user.id) == []
    other_remaining = (
        db.query(SeriesSample)
        .filter_by(
            data_source_id=other_source.id,
            series_type_definition_id=gut_type_id,
            recorded_at=other_recorded_at,
        )
        .one_or_none()
    )
    assert other_remaining is not None

    remaining_rollups = (
        db.query(SeriesAggregate)
        .filter_by(data_source_id=throne_source.id, series_type_definition_id=gut_type_id)
        .all()
    )
    assert [agg.period_start.date() for agg in remaining_rollups] == [date(2026, 1, 5)]
    dirty_spy.assert_called_once()
    assert dirty_spy.call_args.args[1] == {
        (throne_source.id, date(2026, 1, 5)),
        (throne_source.id, date(2026, 1, 12)),
    }
