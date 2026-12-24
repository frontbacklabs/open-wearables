"""Exercise real handlers and each privacy boundary independently using synthetic data."""

import ast
import json
import logging
import re
import sys
import threading
import warnings
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
from celery import Celery
from celery.app.trace import LOG_RECEIVED, LOG_SUCCESS
from celery.utils.log import LoggingProxy
from celery.worker.consumer.consumer import Consumer
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from psycopg import OperationalError
from pydantic import BaseModel, TypeAdapter, ValidationError, field_validator
from pytest_mock import MockerFixture
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from uvicorn.protocols.http.h11_impl import RequestResponseCycle

from app.config import Settings, settings
from app.database import engine
from app.integrations.celery.core import setup_celery_logging
from app.main import _record_cause, http_exception_handler_with_body_log
from app.middlewares import _log_path, add_access_log_middleware
from app.repositories.series_aggregate_repository import day_value
from app.schemas.enums.series_types import SeriesType
from app.services.providers import api_client
from app.services.providers.apple.apple_xml.xml_service import XMLService
from app.services.providers.fitbit.workouts import FitbitWorkouts
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.google_health.webhook_handler import GoogleWebhookHandler
from app.services.providers.polar.data_247 import Polar247Data
from app.services.providers.sensorbio.data_247 import SensorBio247Data
from app.services.providers.sync_247_result import Sync247Run
from app.services.providers.withings.webhook_service import WithingsWebhookService
from app.services.providers.withings.workouts import WithingsWorkouts
from app.services.sdk.import_service import ImportService
from app.utils.config_utils import AccessLogLevel, EnvironmentType, LogFormat
from app.utils.exceptions import InvalidInputError, ProviderError, UpstreamError
from app.utils.logging_setup import (
    JsonFormatter,
    SafeFormatter,
    TextFormatter,
    configure_logging,
    describe_error,
    render_exception,
    safe_fields,
    scrub_text,
)
from app.utils.structured_logging import get_logger
from tests.factories import DataSourceFactory

MARKER = f"synthetic_{uuid4().hex}"
logger = get_logger(__name__)


@pytest.fixture(params=list(LogFormat))
def output(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> pytest.CaptureFixture[str]:
    monkeypatch.setattr(settings, "log_format", request.param)
    monkeypatch.setattr(settings, "log_level", None)
    monkeypatch.setattr(logging, "raiseExceptions", True)
    monkeypatch.setattr(warnings, "showwarning", warnings.showwarning)
    monkeypatch.setattr(logging, "captureWarnings", logging.captureWarnings)
    monkeypatch.setattr(sys, "excepthook", sys.__excepthook__)
    monkeypatch.setattr(threading, "excepthook", threading.__excepthook__)
    for name in (
        "",
        "app",
        "celery",
        "celery.app.trace",
        "celery.task",
        "uvicorn",
        "uvicorn.error",
        "uvicorn.access",
        "celery.redirected",
    ):
        target = logging.getLogger(name)
        monkeypatch.setattr(target, "handlers", target.handlers.copy() if name == "app" else [])
        monkeypatch.setattr(target, "filters", [])
        monkeypatch.setattr(target, "level", logging.INFO)
        monkeypatch.setattr(target, "propagate", True)
    return capsys


@pytest.fixture(params=["api", "worker"])
def start_logs(
    request: pytest.FixtureRequest, output: pytest.CaptureFixture[str]
) -> Callable[[], pytest.CaptureFixture[str]]:
    # Bind stream handlers during the call phase, after pytest swaps the setup streams out.
    def start() -> pytest.CaptureFixture[str]:
        logging.getLogger().addHandler(logging.StreamHandler(sys.stdout))
        configure_logging()
        uvicorn = logging.getLogger("uvicorn")
        uvicorn.handlers = [logging.StreamHandler(sys.stderr)]
        uvicorn.propagate = False
        configure_logging()
        if request.param == "worker":
            setup_celery_logging()
        return output

    return start


def checked(logs: pytest.CaptureFixture[str], *markers: str) -> str:
    out, err = logs.readouterr()
    for value in (MARKER, *markers):
        assert value not in out
        assert value not in err
    assert "Logging error" not in err
    return out + err


def _chain() -> None:
    try:
        raise ValueError(MARKER)
    except ValueError as cause:
        cause.add_note(MARKER)
        raise ExceptionGroup(MARKER, [RuntimeError(MARKER)]) from cause


def test_renderer() -> None:
    with pytest.raises(ExceptionGroup) as caught:
        _chain()
    error = caught.value
    error.__context__ = KeyError(MARKER)
    error.__context__.__cause__ = error
    rendered = render_exception(error)
    assert MARKER not in rendered
    assert {"ValueError", "RuntimeError", "ExceptionGroup", "KeyError"} <= set(rendered.splitlines())
    for part in (
        "test_log_privacy.py",
        "line ",
        "in _chain",
        "raise ValueError(MARKER)",
    ):
        assert part in rendered


@pytest.mark.filterwarnings("always::UserWarning")
def test_serializer_warning(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    class Sample(BaseModel):
        hr: int

    logs = start_logs()
    for capture in (None, True, False, True):
        # Celery enables warning capture after running our setup_logging receiver.
        if capture is not None:
            logging.captureWarnings(capture)
        Sample.model_construct(hr=MARKER).model_dump_json()
        line = checked(logs)
        assert re.fullmatch(r".+\.py:\d+: UserWarning\n", line)
    warnings.showwarning(UserWarning(MARKER), UserWarning, "probe.py", 12, line=MARKER)
    assert checked(logs) == "probe.py:12: UserWarning\n"


def test_warning_logger(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    warning_logger = logging.getLogger("py.warnings")
    warning_logger.warning("%s", MARKER)
    preformatted = f"invalid {MARKER}"
    warning_logger.warning(preformatted)
    line = checked(logs)
    assert "py.warnings" in line
    assert "test_warning_logger" in line
    assert "%s" not in line


def test_library_messages(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    for name in ("botocore", "redis", "invented.library", "uvicorn.error", "celery.worker", "asyncio"):
        library = logging.getLogger(name)
        library.warning("retrying connection in %s seconds", 12)
        library.error("connection timed out")
        line = checked(logs)
        assert "retrying connection in 12 seconds" in line
        assert "connection timed out" in line


def test_transport(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    for error in (
        RedisTimeoutError("redis read timed out"),
        OperationalError("connection refused"),
        httpx.ReadTimeout("response timed out"),
        OSError("network unavailable"),
    ):
        logger.warning("retry", error=describe_error(error), exc_info=error)
        line = checked(logs)
        assert type(error).__name__ in line
        assert str(error) in line
    assert describe_error(OperationalError(f"DETAIL: {MARKER}")) == "OperationalError"


def test_url_credentials(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    url = f"https://fake:{MARKER}@example.invalid/retry?client_secret={MARKER}&name=synthetic"
    error = httpx.ConnectError(f"timeout contacting {url}")
    text = describe_error(error)
    assert text == "ConnectError: timeout contacting https://example.invalid/retry"
    logger.error("retrying", exc_info=error)
    logging.getLogger("httpx").warning("retry %s", url)
    line = checked(logs)
    assert "example.invalid/retry" in line
    assert "client_secret" not in line
    assert "name=synthetic" not in line


def test_app_message(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    error = InvalidInputError("Missing required period")
    logger.warning("rejected", error=describe_error(error), exc_info=error)
    assert "InvalidInputError: Missing required period" in checked(logs)
    with pytest.raises(NotImplementedError) as caught:
        FitbitWorkouts._extract_dates(MagicMock(), None, None)
    assert "Use _parse_fitbit_dates" in describe_error(caught.value)
    logger.warning("unsupported", exc_info=caught.value)
    assert "Use _parse_fitbit_dates" in checked(logs)


def test_rejected_values(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    with pytest.raises(ValueError, match=MARKER) as number:
        day_value(MagicMock(avg=MARKER), SeriesType.heart_rate)
    with pytest.raises(ValueError, match=MARKER) as date:
        FitbitWorkouts._parse_fitbit_dates(MagicMock(), MARKER, 100)
    for error in (number.value, date.value):
        assert MARKER in str(error)
        assert describe_error(error) == "ValueError"
        logger.warning("conversion", error=describe_error(error), exc_info=error)
        assert "ValueError" in checked(logs)


def test_unsafe_messages(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    with pytest.raises(ValueError, match=MARKER) as date:
        XMLService("fake")._parse_date_fields({"startDate": MARKER})
    with pytest.raises(ValueError, match="missing timezone") as offset:
        FitbitWorkouts._parse_fitbit_dates(MagicMock(), "2001-03-04T03:33:22", 100)
    assert "2001-03-04" not in describe_error(offset.value)
    for error in (
        date.value,
        InvalidInputError(f"Invalid payload: {MARKER}"),
        ProviderError("polar", MARKER, upstream_status=502),
        UpstreamError(MARKER),
    ):
        assert MARKER not in describe_error(error)
        logger.warning("rejected", error=describe_error(error), exc_info=error)
        assert type(error).__name__ in checked(logs)


def test_validation_fields(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    class Reading(BaseModel):
        sample: str
        period: int

        @field_validator("sample")
        @classmethod
        def reject(cls, value: str) -> str:
            raise ValueError(f"rejected {value}")

    logs = start_logs()
    Polar247Data._parse(MagicMock(), {"sample": MARKER, "period": MARKER}, Reading, "fake", "daily")
    SensorBio247Data._parse(MagicMock(), {"sample": MARKER, "period": MARKER}, Reading, "nightly", "fake")
    line = checked(logs)
    assert "nightly" in line
    assert "sample: value_error" in line
    assert "period: int_parsing" in line
    assert "daily" in line


def test_validation_sites(start_logs: Callable[[], pytest.CaptureFixture[str]], mocker: MockerFixture) -> None:
    logs = start_logs()
    mocker.patch(
        "app.services.providers.withings.webhook_service.withings_request",
        return_value={"profiles": [{"appli": MARKER, "callbackurl": MARKER}]},
    )
    WithingsWebhookService(MagicMock(), MagicMock())._list_subscriptions(MagicMock(), "fake")
    assert "appli: int_parsing" in checked(logs)

    class Sample(BaseModel):
        interval: int

    with pytest.raises(ValidationError) as caught:
        Sample.model_validate({"interval": MARKER})
    service = MagicMock(spec=ImportService)
    service._parse_json_content.return_value = {"provider": "apple"}
    service.load_data.side_effect = caught.value
    result = ImportService.import_data_from_request(service, MagicMock(), "{}", "application/json", "fake")
    assert result.status_code == 400
    line = checked(logs)
    for label in ("first_error_loc", "interval", "first_error_type", "int_parsing"):
        assert label in line


def test_sync_summary(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    run = Sync247Run("fake", MagicMock(), "user")
    run.result.record("sleep", 2, truncated=True)
    run.result.fail("steps", ProviderError("fake", MARKER, upstream_status=503))
    run.log_summary()
    line = checked(logs)
    for label in ("synced", "sleep", "truncated", "failures", "steps", "http_503"):
        assert label in line


def test_lifecycle(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    for message in ("Application startup complete.", "Application shutdown complete."):
        logging.getLogger("uvicorn.error").warning(message)
        assert message in checked(logs)
    logging.getLogger("celery.apps.worker").info("%s ready.", "fake-worker")
    assert "fake-worker ready." in checked(logs)
    context = {"name": "fake.task", "id": "task-id", "args": MARKER, "kwargs": MARKER}
    logging.getLogger("celery.worker.strategy").info(LOG_RECEIVED, context)
    assert "fake.task[task-id] received" in checked(logs)
    logging.getLogger("celery.app.trace").info(LOG_SUCCESS, {**context, "runtime": 0.2, "return_value": MARKER})
    assert "fake.task[task-id] succeeded in 0.2s" in checked(logs)


def test_driver_diagnostics(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    def fail() -> None:
        raise RuntimeError(MARKER)

    logs = start_logs()
    driver = logging.getLogger("psycopg.pool")
    driver.warning("pool unavailable %s", "retrying")
    line = checked(logs)
    assert "psycopg.pool" in line
    assert "pool unavailable retrying" in line
    path = "/fake/sqlalchemy/dialects/postgresql/psycopg.py"
    fail.__code__ = fail.__code__.replace(co_filename=path)
    try:
        fail()
    except RuntimeError:
        driver.exception("driver failure")
    line = checked(logs)
    assert path in line
    assert "in fail" in line
    assert "RuntimeError" in line
    for prefix in (
        "psycopg.errors.InvalidTextRepresentation: ",
        "(psycopg.errors.CheckViolation) ",
        "asyncpg.DataError: ",
    ):
        message = prefix + MARKER
        logger.info(message)
        assert "[Filtered]" in checked(logs)


def test_handlers(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    with pytest.raises(ValidationError) as caught:
        TypeAdapter(int).validate_python(MARKER)
    logger.error("validation failed", exc_info=caught.value)
    assert "ValidationError" in checked(logs)
    for name in ("root", "asyncio", "uvicorn.error", "celery"):
        try:
            _chain()
        except ExceptionGroup:
            logging.getLogger(name).exception("failure %s", MARKER)
        line = checked(logs)
        assert "ExceptionGroup" in line
        assert "ValueError" in line
        assert "_chain" in line
    sys.excepthook(ValueError, ValueError(MARKER), None)
    assert "ValueError" in checked(logs)
    thread = threading.Thread(target=_chain)
    thread.start()
    thread.join()
    assert "ExceptionGroup" in checked(logs)
    LoggingProxy(logging.getLogger("celery.redirected"), logging.WARNING).write(MARKER)
    assert "redirected" in checked(logs)


@pytest.mark.asyncio
async def test_unhandled_asgi_exception(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    cycle = MagicMock(spec=RequestResponseCycle)
    cycle.logger = logging.getLogger("uvicorn.error")
    cycle.response_started = False
    cycle.scope = {"type": "http"}
    await RequestResponseCycle.run_asgi(cycle, AsyncMock(side_effect=ArithmeticError(MARKER)))
    cycle.send_500_response.assert_awaited_once()
    line = checked(logs)
    assert "ArithmeticError" in line
    assert "in run_asgi" in line


def test_access(start_logs: Callable[[], pytest.CaptureFixture[str]], monkeypatch: pytest.MonkeyPatch) -> None:
    logs = start_logs()
    app = FastAPI()
    monkeypatch.setattr(settings, "access_log_level", AccessLogLevel.ALL)
    add_access_log_middleware(app)

    @app.get("/fake")
    def fail() -> None:
        raise ArithmeticError(MARKER)

    assert TestClient(app, raise_server_exceptions=False).get("/fake").status_code == 500
    line = checked(logs)
    assert "http_request" in line
    assert "ArithmeticError" in line
    assert "in fail" in line


def test_access_detail(start_logs: Callable[[], pytest.CaptureFixture[str]], monkeypatch: pytest.MonkeyPatch) -> None:
    logs = start_logs()
    app = FastAPI()
    monkeypatch.setattr(settings, "access_log_level", AccessLogLevel.ALL)
    monkeypatch.setattr(settings, "log_error_response_body", True)
    app.add_exception_handler(HTTPException, http_exception_handler_with_body_log)
    add_access_log_middleware(app)

    @app.get("/missing")
    def missing() -> None:
        raise HTTPException(status_code=404, detail="Unknown resource")

    query = f"period=daily&client_secret={MARKER}"
    request = Request({"type": "http", "path": "/missing", "headers": [], "query_string": query.encode()})
    assert _log_path(request) == "/missing?period=daily&client_secret=REDACTED"
    response = TestClient(app).get(f"/missing?{query}")
    assert response.status_code == 404
    line = checked(logs)
    assert "period=daily" in line
    assert "response_body" in line
    assert "Unknown resource" in line


def test_xml_reasons(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    service = XMLService("fake")
    service.stats.sleep.skip("unknown_sleep_stage:" + MARKER)
    service.stats.sleep.skip("unknown_sleep_stage:second")
    service._log_parse_summary()
    assert "unknown_sleep_stage: 2" in checked(logs)
    assert MARKER in service.stats.get_skip_summary()["sleep"]


def test_engines() -> None:
    assert engine.hide_parameters is True
    migration = Path("migrations/env.py")
    [builder] = [
        node
        for node in ast.walk(ast.parse(migration.read_text()))
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "engine_from_config"
    ]
    assert any(kw.arg == "hide_parameters" and ast.literal_eval(kw.value) is True for kw in builder.keywords)


def test_database(start_logs: Callable[[], pytest.CaptureFixture[str]], db: Session) -> None:
    logs = start_logs()
    source = DataSourceFactory()
    db.flush()
    synthetic = str(100_000_000 + uuid4().int % 900_000_000)
    statement = text(
        "INSERT INTO series_sample(data_source_id, series_type_definition_id, recorded_at, value) "
        "VALUES (:source, 1, :at, :reading)"
    )
    params = {"source": source.id, "at": datetime(2025, 1, 1), "reading": Decimal(synthetic)}
    db.execute(statement, params)
    for at, state in ((None, "23502"), (params["at"], "23505")):
        with pytest.raises(IntegrityError) as caught, db.begin_nested():
            db.execute(statement, params | {"at": at})
        exc = caught.value
        assert synthetic in str(exc)
        if at:
            assert "DETAIL:" in str(exc)
            assert str(source.id) in str(exc)
        logger.error("write failed", exc_info=exc)
        line = checked(logs, synthetic, str(source.id))
        assert state in line
        assert "IntegrityError" in line
        if at:
            assert "uq_series_sample_source_type_time" in line


def test_provider(start_logs: Callable[[], pytest.CaptureFixture[str]], mocker: MockerFixture) -> None:
    logs = start_logs()
    mocker.patch.object(api_client, "get_valid_token", return_value="fake")
    mocker.patch.object(api_client, "_note_auth_success")
    call = mocker.patch.object(httpx.Client, "request")
    for status, body in [(502, MARKER), (200, json.dumps({"error": MARKER, "code": "BAD_WINDOW"})), (200, MARKER)]:
        call.return_value = httpx.Response(status, text=body, request=httpx.Request("GET", "https://example.invalid"))
        with pytest.raises(ProviderError) as caught:
            api_client.make_authenticated_request(
                MagicMock(), "user", MagicMock(), MagicMock(), "https://example.invalid", "garmin", "/fake"
            )
        assert MARKER in (caught.value.upstream_body or "")
        line = checked(logs)
        assert "garmin" in line
        assert str(status) in line
        assert "status_code" in line
        if "BAD_WINDOW" in body:
            assert "BAD_WINDOW" in line


def test_tasks(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    app = Celery("fake", broker="memory://", set_as_current=False)

    @app.task(name="fake.echo", shared=False)
    def echo(value: str) -> str:
        return value

    @app.task(name="fake.fail", shared=False)
    def fail(value: str) -> None:
        raise LookupError(value)

    try:
        echo.apply(args=(MARKER,), task_id="return-id")
        line = checked(logs)
        assert "fake.echo[return-id]" in line
        assert "succeeded in" in line
        fail.apply(args=(MARKER,), task_id="failure-id", throw=False)
        line = checked(logs)
        assert "fake.fail[failure-id]" in line
        assert "LookupError" in line
    finally:
        app.close()


def test_consumer(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    consumer = MagicMock(spec=Consumer)
    consumer.app = MagicMock()
    consumer.connection_errors = ()
    consumer.event_dispatcher = None
    message = MagicMock(body=MARKER.encode(), headers={"task": "fake.unknown", "id": "unknown-id", "argsrepr": MARKER})
    try:
        raise KeyError(MARKER)
    except KeyError as exc:
        Consumer.on_unknown_task(consumer, None, message, exc)
        line = checked(logs)
        assert "fake.unknown[unknown-id]" in line
        assert "KeyError" in line
        Consumer.on_invalid_task(consumer, MARKER, message, exc)
        Consumer.on_decode_error(consumer, message, exc)
        consumer._message_report.return_value = MARKER
        Consumer.on_unknown_message(consumer, MARKER, message)
        assert checked(logs).count("consumer message rejected") == 3


def test_raw_fields(start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    Garmin247Data._extract_sleep_stages_from_map(MagicMock(), {"deep": [{"startTimeInSeconds": MARKER}]})
    assert "Invalid sleep stage" in checked(logs)
    with pytest.raises(InvalidInputError):
        GoogleWebhookHandler.parse_payload(MagicMock(), MARKER.encode())
    assert "body_len" in checked(logs)
    WithingsWorkouts._to_ymd(MARKER)
    assert "Unparseable Withings" in checked(logs)
    logger.info("safe", invented={"reading": [MARKER]}, issue=ValueError(MARKER))
    assert "ValueError" in checked(logs)


def test_fields() -> None:
    assert (
        safe_fields(
            dict.fromkeys(
                [
                    "error_msg",
                    "prompt",
                    "activity_type",
                    "activity_name",
                    "workout_type",
                    "sport_name",
                    "callback_url",
                    "object_key",
                    "file_key",
                    "cert_url",
                    "filename",
                    "response_body",
                    "body",
                    "interval_data",
                    "body_preview",
                    "sleep_stage",
                    "value",
                    "response",
                    "detail",
                    "data_247",
                    "first_error_msg",
                ],
                MARKER,
            )
        )
        == {}
    )
    for value in ([[MARKER]], {"a": [MARKER]}, MARKER.encode(), object()):
        assert safe_fields({"new": value}) == {}
    assert safe_fields({"issue": ValueError(MARKER)}) == {"issue": "ValueError"}
    identifier = uuid4()
    assert safe_fields({"custom": ["safe", 3, True, identifier], "tags": {"kind": "rt-" + MARKER}}) == {
        "custom": ["safe", 3, True, identifier],
        "tags": {"kind": "[Filtered]"},
    }
    assert safe_fields(
        {"id": identifier, "when": datetime(2025, 1, 1), "size": Decimal("4.5"), "mode": LogFormat.JSON}
    ) == {
        "id": identifier,
        "when": "2025-01-01 00:00:00",
        "size": "4.5",
        "mode": LogFormat.JSON,
    }
    assert safe_fields(
        {"active_tasks": [{"id": "fake", "args": MARKER}], "by_type": {"sleep": 1, "extra": MARKER}}
    ) == {
        "by_type": {"sleep": 1, "extra": MARKER},
    }


@pytest.mark.parametrize(
    "prefix",
    [
        "[parameters: ",
        "DETAIL: first\n",
        r"DETAIL: first\n",
        "Failing row contains ",
        "input_value=",
        "invalid input syntax for type numeric: ",
        "ERROR: ",
        "rt-",
        "sk-",
    ],
)
def test_backstop(prefix: str, start_logs: Callable[[], pytest.CaptureFixture[str]]) -> None:
    logs = start_logs()
    message = prefix + MARKER
    assert MARKER not in scrub_text(message)
    logging.getLogger("plain").info(message)
    logger.info(message)
    assert "[Filtered]" in checked(logs)


def test_final_line() -> None:
    # The name bypasses both message and attribute redaction.
    for formatter in (SafeFormatter("%(name)s %(message)s"), JsonFormatter(), TextFormatter()):
        for prefix in ("sk-", "DETAIL: first\n"):
            record = logging.LogRecord(prefix + MARKER, logging.ERROR, __file__, 1, "test", (), None)
            line = formatter.format(record)
            assert MARKER not in line
            assert "[Filtered]" in line
            if isinstance(formatter, JsonFormatter):
                json.loads(line)


def test_cause() -> None:
    request = Request({"type": "http"})
    _record_cause(request, ValueError(MARKER))
    assert request.state.error_cause_type == "ValueError"
    assert request.state.error_cause_msg == "ValueError"
    _record_cause(request, InvalidInputError("Missing scope"))
    assert request.state.error_cause_msg == "InvalidInputError: Missing scope"


def test_production() -> None:
    with pytest.raises(ValidationError, match="Raw payload logging"):
        Settings(environment=EnvironmentType.PRODUCTION, raw_payload_storage="log")


def test_no_unsafe_log_calls() -> None:
    violations = []
    for path in Path("app").rglob("*.py"):
        tree = ast.parse(path.read_text())
        exceptions = {node.name for node in ast.walk(tree) if isinstance(node, ast.ExceptHandler)} | {
            "e",
            "exc",
            "error",
            "cause",
        }
        for call in ast.walk(tree):
            if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Attribute):
                continue
            if call.func.attr not in {"debug", "info", "warning", "error", "exception", "critical", "log"}:
                continue
            for node in ast.walk(call):
                unsafe = isinstance(node, ast.Attribute) and node.attr in {"text", "upstream_body"}
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in {"str", "repr"}:
                    unsafe |= any(isinstance(arg, ast.Name) and arg.id in exceptions for arg in node.args)
                if isinstance(node, ast.FormattedValue):
                    unsafe |= isinstance(node.value, ast.Name) and node.value.id in exceptions
                if isinstance(node, ast.keyword) and node.arg in {
                    "error_msg",
                    "prompt",
                    "activity_type",
                    "activity_name",
                    "workout_type",
                    "sport_name",
                    "callback_url",
                    "object_key",
                    "file_key",
                    "cert_url",
                    "filename",
                    "response_body",
                    "body_preview",
                    "interval_data",
                    "sleep_stage",
                    "value",
                    "response",
                    "data_247",
                    "detail",
                    "first_error_msg",
                }:
                    unsafe = True
                if unsafe:
                    violations.append(f"{path}:{call.lineno}")
    assert not violations


def test_worker_formatter(output: pytest.CaptureFixture[str], mocker: MockerFixture) -> None:
    if settings.log_format is LogFormat.LEGACY:
        # Check the signal's handler before process-wide setup can repair it.
        mocker.patch("app.integrations.celery.core.configure_logging")
        setup_celery_logging()
        [handler] = logging.getLogger("celery").handlers
        assert isinstance(handler.formatter, SafeFormatter)
    else:
        setup_celery_logging()
        assert logging.getLogger("celery").propagate
