"""Process-wide log output selected by LOG_FORMAT and LOG_LEVEL.

App code logs through the ``app`` logger (see ``app.utils.structured_logging``). It has a
stdout handler of its own and does not propagate, so its lines look the same whatever the
root, uvicorn and Celery loggers are set up with: one JSON object per line in ``legacy``
(the default) and ``json``, a readable line in ``text``.

``legacy`` keeps the output of everything else as it was before these settings existed:
stdlib loggers print plain text through the handlers set up in ``app.main`` and the Celery
``setup_logging`` signal. ``json`` and ``text`` route every other stdlib record through one
stdout handler with a matching formatter.
"""

import copy
import dis
import json
import logging
import re
import sys
import threading
import traceback
import warnings
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from types import CodeType, TracebackType
from typing import Any, TextIO
from uuid import UUID

from celery.utils.log import LoggingProxy
from fastapi.exceptions import RequestValidationError
from psycopg import Error as PsycopgError
from psycopg import OperationalError
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import StatementError

from app.config import settings
from app.integrations import otel
from app.utils.config_utils import LogFormat
from app.utils.exceptions import AppError, ProviderError, UpstreamError
from app.utils.webhook_callback import redact_callback_url

APP_LOGGER = "app"
# Record attribute holding what app code passed to the logger: {"provider", "attributes"}.
STRUCTURED = "structured"
# Line fields app attributes cannot replace.
BASE_FIELDS = frozenset({"timestamp", "level", "message", "provider"})
# Line fields of a record with an exception.
EXCEPTION_FIELDS = frozenset({"error_type", "traceback"})

# Loggers that come with their own level from uvicorn's or Celery's logging setup, so the
# root level alone would not apply LOG_LEVEL to them.
_FRAMEWORK_LOGGERS = ("uvicorn", "uvicorn.error", "celery")


def json_serial(obj: Any) -> str:
    """JSON serializer for objects not serializable by default json code"""
    if isinstance(obj, UUID):
        return str(obj)
    raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")


def min_log_level() -> int | None:
    """The LOG_LEVEL threshold, or None when LOG_LEVEL is not set."""
    if settings.log_level is None:
        return None
    return logging.getLevelNamesMapping()[settings.log_level.value]


def from_app_code(record: logging.LogRecord) -> bool:
    return record.name == APP_LOGGER or record.name.startswith(f"{APP_LOGGER}.")


def _structured(record: logging.LogRecord) -> tuple[str | None, dict[str, Any]]:
    structured = getattr(record, STRUCTURED, None) or {}
    return structured.get("provider"), structured.get("attributes") or {}


def _exception_type(record: logging.LogRecord) -> type[BaseException] | None:
    return record.exc_info[0] if record.exc_info else None


# Values after these markers can include arbitrary quoting, line breaks and
# truncated reprs. Match driver errors only at an exception delimiter so
# logger names (psycopg.pool) and source paths (psycopg.py) survive.
_UNSAFE_TAIL = re.compile(
    r"\[parameters:|DETAIL:|Failing row contains|input_value\s*=|"
    r"\b(?:ERROR|FATAL):|\b(?:psycopg\w*|asyncpg)(?:\.\w+)+(?:\)|\s*:)"
    r"|\b(?:invalid input syntax for type|invalid byte sequence|malformed array literal|"
    r"duplicate key value|new row for relation|value too long for type)\b",
    re.IGNORECASE,
)
_TOKEN = re.compile(r"\b(?:rt|sk)-[a-zA-Z0-9._~+/=-]+")
# Query strings can contain OAuth secrets even in transport error messages.
_URL = re.compile(r"""([a-zA-Z][a-zA-Z0-9+.-]*://)([^\s/'"?#\\]+)([^\s'"?#\\]*)(?:[?#][^\s'"\\]*)?""")
_CREDENTIAL = re.compile(
    r"(?i)\b(authorization|bearer|password|client_secret|api[_-]?key|access_token|refresh_token)"
    r"(\s*[:=]\s*|\s+)(?:bearer\s+)?[^\s,;&\"']+"
)
_DROPPED_FIELDS = frozenset(
    {
        "args",
        "kwargs",
        "argsrepr",
        "kwargsrepr",
        "result",
        "return_value",
        "headers",
        "body",
        "request_body",
        "payload",
        "response",
        "response_body",
        "upstream_body",
        "body_preview",
        "interval_data",
        "sleep_stage",
        "value",
        "data_247",
        "prompt",
        "failed_row",
        "parameters",
        "activity_name",
        "activity_type",
        "workout_type",
        "sport_name",
        "filename",
        "file_name",
        "file_key",
        "object_key",
        "cert_url",
        "callback_url",
        "error_msg",
        "exception_message",
        "exception.message",
        "error_detail",
        "first_error_msg",
        "detail",
        "input",
        "ctx",
    }
)
_FLAT_TYPES = (str, int, UUID)
_CREDENTIAL_NAMES = frozenset(
    {
        "password",
        "id_token",
        "x-api-key",
        "code_verifier",
        "token",
        "secret",
        "client_secret",
        "api_key",
        "authorization",
        "access_token",
        "refresh_token",
        "nexttoken",
        "verification_token",
        "hub.verify_token",
        "callback_token",
        "cookie",
    }
)


class ResponseDetail(str):
    """Only the access logger can opt a local, size-capped 4xx detail into response_body."""


def scrub_text(text: str) -> str:
    match = _UNSAFE_TAIL.search(text)
    if match:
        text = text[: match.start()] + "[Filtered]"
    if "://" in text:
        text = _URL.sub(lambda m: m[1] + m[2].rsplit("@", 1)[-1] + m[3], text)
    text = redact_callback_url(text)
    text = _CREDENTIAL.sub(r"\1\2[Filtered]", text)
    return _TOKEN.sub("[Filtered]", text)


def _explicit_app_raise(error: BaseException) -> CodeType | None:
    # Look at the actual failing opcode. A CALL to float() or fromisoformat()
    # in the very same frame can raise a ValueError containing rejected input.
    tb = error.__traceback__
    if tb is None:
        return None
    while tb.tb_next is not None:
        tb = tb.tb_next
    frame = tb.tb_frame
    if (
        frame.f_globals.get("__name__", "").startswith("app.")
        and frame.f_code.co_code[tb.tb_lasti] == dis.opmap["RAISE_VARARGS"]
    ):
        return frame.f_code
    return None


def validation_rules(error: ValidationError | RequestValidationError) -> list[str]:
    """Use only the field location and rule, including for custom validators."""
    return [f"{'.'.join(map(str, item['loc']))}: {item['type']}" for item in error.errors()]


def provider_code(value: object) -> str | None:
    if isinstance(value, (str, int)) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,48}", str(value)):
        return str(value)
    return None


# These raise sites build a client-facing message from a rejected value or
# provider text. Keep its diagnostic prefix without changing the actual error.
_UNSAFE_MESSAGES = (
    "Fitbit startTime is missing timezone offset",
    "Invalid date format for field",
    "Invalid payload",
    "Strava subscription list failed",
    "Could not read google_service_account_file",
    "Payload reference must be an s3:// URI",
    "Malformed S3 payload reference",
    "Invalid duration",
    "Invalid datetime format",
    "Invalid cursor format",
    "Unsupported provider",
    "Unknown provider",
    "Unknown detail type",
    "Unknown token type",
    "Withings subscription sync failed",
    "Unknown stage_profile",
    "duration_min_minutes",
    "Sum of max percentages",
    "calories_range",
)


def _error_detail(error: BaseException) -> str:
    # Alembic imports the logger on every invocation. Load client libraries
    # only when an exception actually needs their transport error types.
    import httpx
    from botocore.exceptions import ConnectionClosedError, ReadTimeoutError
    from botocore.exceptions import ConnectionError as BotoConnectionError

    from app.integrations.license_server import LicenseServerError, LicenseServerUnavailableError

    if isinstance(error, (ValidationError, RequestValidationError)):
        return "; ".join(validation_rules(error))
    if isinstance(error, httpx.HTTPStatusError):
        return f"HTTP {error.response.status_code}"
    if isinstance(error, PsycopgError):
        if isinstance(error, OperationalError) and not error.diag.message_detail and "DETAIL:" not in str(error):
            return str(error)
        return ""
    if isinstance(error, OSError):
        return error.strerror or str(error)
    if isinstance(
        error,
        (
            httpx.TransportError,
            RedisConnectionError,
            RedisTimeoutError,
            BotoConnectionError,
            ConnectionClosedError,
            ReadTimeoutError,
        ),
    ):
        return str(error)
    if isinstance(error, (LicenseServerError, LicenseServerUnavailableError)) or (
        isinstance(error, AppError) and isinstance(error.__cause__, LicenseServerError)
    ):
        code = provider_code(getattr(error.__cause__ or error, "code", None))
        return f"License server request failed ({code})" if code else "License server request failed"
    # An adapter may also construct an UpstreamError from a response. Only
    # reuse detail that is a literal in the code that raised it.
    if isinstance(error, UpstreamError) and (site := _explicit_app_raise(error)) and error.detail in site.co_consts:
        return error.detail
    if isinstance(error, ProviderError):
        status_code = getattr(error, "withings_status", None) or error.upstream_status
        status = f" (status {status_code})" if status_code is not None else ""
        return f"{error.provider} API request failed{status}"
    if isinstance(error, UpstreamError):
        return "Upstream request failed"
    if not (
        isinstance(error, AppError)
        or type(error).__module__.startswith("app.")
        or (type(error).__module__ == "builtins" and _explicit_app_raise(error))
    ):
        return ""
    detail = str(error)
    for prefix in _UNSAFE_MESSAGES:
        if detail.startswith(prefix):
            return prefix
    if detail.startswith("Field '") and "does not exist on model" in detail:
        return "Unknown model field"
    if detail.startswith("Documents version "):
        return "Documents version is not current"
    if "need 0 <= min" in detail:
        return "Invalid stage distribution"
    return detail


def describe_error(error: BaseException) -> str:
    """Describe the error for logs only, without changing its response or stored text."""
    name = type(error).__name__
    try:
        detail = _error_detail(error)
        return scrub_text(f"{name}: {detail}") if detail else name
    except Exception:
        return name


def _flat_value(value: Any) -> Any:
    return scrub_text(value) if isinstance(value, str) else value


def safe_fields(attributes: dict[str, Any]) -> dict[str, Any]:
    """Keep scalar metadata and one level of simple labels, IDs and counts."""
    fields: dict[str, Any] = {}
    for key, value in attributes.items():
        name = key.lower()
        if name == "response_body" and isinstance(value, ResponseDetail):
            fields[key] = value
        elif name in _DROPPED_FIELDS:
            continue
        elif name in _CREDENTIAL_NAMES:
            fields[key] = "[Filtered]"
        elif isinstance(value, BaseException):
            fields[key] = describe_error(value)
        elif isinstance(value, (list, tuple)) and all(isinstance(item, _FLAT_TYPES) for item in value):
            fields[key] = [_flat_value(item) for item in value]
        elif isinstance(value, dict) and all(
            isinstance(k, _FLAT_TYPES) and isinstance(v, _FLAT_TYPES) for k, v in value.items()
        ):
            fields[key] = {
                scrub_text(str(k)): "[Filtered]" if str(k).lower() in _CREDENTIAL_NAMES else _flat_value(v)
                for k, v in value.items()
                if str(k).lower() not in _DROPPED_FIELDS
            }
        elif value is None or isinstance(value, (*_FLAT_TYPES, float)):
            fields[key] = _flat_value(value)
        elif isinstance(value, (date, time, timedelta, Decimal, Enum)):
            fields[key] = scrub_text(str(value))
    return fields


def render_exception(exc: BaseException, tb: TracebackType | None = None) -> str:
    """Walk exception links without including exception notes or frame locals."""
    seen: set[int] = set()
    lines: list[str] = []

    def visit(error: BaseException, trace: TracebackType | None = None) -> None:
        if id(error) in seen:
            return
        seen.add(id(error))
        for parent in (error.__cause__, error.__context__):
            if parent is not None:
                visit(parent)
        if isinstance(error, BaseExceptionGroup):
            for child in error.exceptions:
                visit(child)
        lines.append("Traceback (most recent call last):")
        for frame in traceback.extract_tb(trace or error.__traceback__):
            lines.append(f'  File "{frame.filename}", line {frame.lineno}, in {frame.name}')
            if frame.line:
                lines.append(f"    {frame.line}")
        label = describe_error(error)
        db_error = error.orig if isinstance(error, StatementError) else error
        if isinstance(db_error, PsycopgError):
            if db_error.sqlstate:
                label += f" SQLSTATE={db_error.sqlstate}"
            if constraint := db_error.diag.constraint_name:
                label += f" constraint={constraint}"
        lines.append(label)

    visit(exc, tb)
    return "\n".join(scrub_text(line) for line in lines)


def _exception_hook(kind: type[BaseException], value: BaseException, tb: TracebackType | None) -> None:
    print(render_exception(value, tb), file=sys.stderr)


def _thread_hook(args: threading.ExceptHookArgs) -> None:
    if args.exc_value is not None and args.exc_type is not SystemExit:
        _exception_hook(args.exc_type, args.exc_value, args.exc_traceback)


def _show_warning(
    message: Warning | str,
    category: type[Warning],
    filename: str,
    lineno: int,
    file: TextIO | None = None,
    line: str | None = None,
) -> None:
    # Never invoke formatwarning: both the message and the source may contain input.
    stream = file or sys.stderr
    if isinstance(stream, LoggingProxy):
        stream = sys.__stderr__
    print(f"{filename}:{lineno}: {category.__name__}", file=stream)


def _capture_warnings(capture: bool) -> None:
    # Celery calls captureWarnings(True) *after* setup_logging. Both standard
    # routes format the warning before the logger can discard its message.
    warnings.showwarning = _show_warning  # ty: ignore[invalid-assignment]


def _celery_message(record: logging.LogRecord) -> str | None:
    # Importing task tracing initializes worker modules, even outside Celery.
    from celery.app.trace import LOG_FAILURE, LOG_IGNORED, LOG_RECEIVED, LOG_REJECTED, LOG_RETRY, LOG_SUCCESS

    # Consumer diagnostics use positional arguments including the *entire*
    # broker message. Only unregistered tasks supply a separate headers map.
    args = record.args
    if record.name.startswith("celery.worker.consumer") and record.funcName in {
        "on_unknown_task",
        "on_unknown_message",
        "on_invalid_task",
        "on_decode_error",
    }:
        if (
            record.funcName == "on_unknown_task"
            and isinstance(args, tuple)
            and len(args) >= 3
            and isinstance(args[2], dict)
        ):
            headers = args[2]
            return f"Received unregistered task {headers.get('task')}[{headers.get('id')}]"
        return f"Celery consumer message rejected ({record.funcName})"
    if record.name == "celery.redirected":
        # LoggingProxy passes one already formatted (possibly partial) line at a time.
        return "Celery redirected output omitted"
    # Project only known task templates. Never format the attached payload,
    # even when the library adds new fields to its context.
    if (
        record.name in ("celery.worker.strategy", "celery.app.trace")
        and record.msg in (LOG_RECEIVED, LOG_SUCCESS, LOG_FAILURE, LOG_REJECTED, LOG_RETRY, LOG_IGNORED)
        and isinstance(args, Mapping)
    ):
        task = f"Task {args.get('name')}[{args.get('id')}]"
        if record.msg == LOG_RECEIVED:
            return f"{task} received"
        if record.msg == LOG_SUCCESS:
            return f"{task} succeeded in {args.get('runtime')}s: <omitted>"
        if record.msg == LOG_RETRY:
            return f"{task} retry"
        return f"{task} failed" if "exc" in args else task
    return None


def safe_message(record: logging.LogRecord) -> str:
    if isinstance(record.msg, BaseException):
        return describe_error(record.msg)
    if record.name == "py.warnings":
        return record.funcName or "warning"
    if record.name.startswith("celery") and (diagnostic := _celery_message(record)):
        return scrub_text(diagnostic)
    if not getattr(record, STRUCTURED, None) and (record.exc_info or record.exc_text):
        # Some libraries already put the exception repr in the message.
        return describe_error(record.exc_info[1]) if record.exc_info and record.exc_info[1] else "Library exception"
    if isinstance(record.args, Mapping) and any(isinstance(arg, BaseException) for arg in record.args.values()):
        mapped = {
            key: describe_error(arg) if isinstance(arg, BaseException) else arg for key, arg in record.args.items()
        }
        return scrub_text(str(record.msg) % mapped)
    if isinstance(record.args, tuple) and any(isinstance(arg, BaseException) for arg in record.args):
        args = tuple(describe_error(arg) if isinstance(arg, BaseException) else arg for arg in record.args)
        return scrub_text(str(record.msg) % args)
    return scrub_text(record.getMessage())


class SafeFormatter(logging.Formatter):
    """Legacy stdout/stderr handlers. Ignore exception text cached by other handlers."""

    def formatException(self, ei: Any) -> str:  # noqa: N802 - logging.Formatter override
        return render_exception(ei[1], ei[2]) if ei[1] is not None else "Unknown exception"

    def format(self, record: logging.LogRecord) -> str:
        safe = copy.copy(record)
        safe.msg = safe_message(record)
        safe.args = ()
        safe.exc_text = None
        safe.stack_info = None
        return scrub_text(super().format(safe))


def _app_fields(record: logging.LogRecord) -> dict[str, Any]:
    """Provider, attributes and exception fields of an app record, in line order."""
    provider, attributes = _structured(record)
    exc_type = _exception_type(record)
    reserved = BASE_FIELDS | EXCEPTION_FIELDS if exc_type is not None else BASE_FIELDS
    fields: dict[str, Any] = {"provider": provider}
    for key, value in safe_fields(attributes).items():
        # An attribute named like a base field must not replace it; keep its value apart.
        fields[f"attr_{key}" if key in reserved else key] = value
    if exc_type is not None:
        fields["error_type"] = exc_type.__name__
    return fields


def _text_value(value: Any) -> str:
    if isinstance(value, (dict, list, tuple)):
        # Already JSON, so only quote it when it contains whitespace.
        text = json.dumps(value, default=str, separators=(",", ":"))
        return json.dumps(text) if any(char.isspace() for char in text) else text
    text = value if isinstance(value, str) else str(value)
    if not text or any(char in text for char in ' ="\n'):
        return json.dumps(text)
    return text


def format_text_line(created: float, level: str, logger_name: str, message: str, fields: dict[str, Any]) -> str:
    """One human-readable line: local time, level, logger, message, then ``key=value`` pairs.

    Fields with a None value are left out.
    """
    timestamp = datetime.fromtimestamp(created).strftime("%H:%M:%S.%f")[:-3]
    line = f"{timestamp} {level.upper():<8} {logger_name}  {message}"
    pairs = " ".join(f"{key}={_text_value(value)}" for key, value in fields.items() if value is not None)
    return f"{line}  {pairs}" if pairs else line


class TextFormatter(SafeFormatter):
    def format(self, record: logging.LogRecord) -> str:
        fields = _app_fields(record) if from_app_code(record) else {}
        line = format_text_line(record.created, record.levelname, record.name, safe_message(record), fields)
        if record.exc_info:
            line = f"{line}\n{self.formatException(record.exc_info)}"
        return scrub_text(line)


def _json_line(entry: dict[str, Any]) -> str:
    # Scrub the serialized line as well, including escaped newlines. If an
    # unsafe tail crossed a field boundary, keep a valid JSON envelope.
    line = json.dumps(entry, default=json_serial)
    if _UNSAFE_TAIL.search(line):
        return json.dumps({"timestamp": entry["timestamp"], "level": entry["level"], "message": "[Filtered]"})
    return scrub_text(line)


class JsonFormatter(SafeFormatter):
    """App records keep the fields app lines have always had: timestamp, level, message,
    provider, then the attributes. Other records carry the logger name and the exception."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, timezone.utc).isoformat()
        if from_app_code(record):
            return self._format_app(record, timestamp)
        entry: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname.lower(),
            "message": safe_message(record),
            "logger": record.name,
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return _json_line(entry)

    def _format_app(self, record: logging.LogRecord, timestamp: str) -> str:
        entry = {
            "timestamp": timestamp,
            "level": record.levelname.lower(),
            "message": safe_message(record),
            **_app_fields(record),
        }
        if _exception_type(record) is not None:
            entry["traceback"] = self.formatException(record.exc_info)
        return _json_line(entry)


class AppFormatter(SafeFormatter):
    """Formatter of the app handler; follows LOG_FORMAT at the time a record is written."""

    def __init__(self) -> None:
        super().__init__()
        self._json = JsonFormatter()
        self._text = TextFormatter()

    def format(self, record: logging.LogRecord) -> str:
        formatter = self._text if settings.log_format is LogFormat.TEXT else self._json
        return formatter.format(record)


class AppHandler(logging.StreamHandler):
    """Writes app lines to the current ``sys.stdout``.

    Stdout, not stderr: some platforms (Railway) turn stderr lines into errors, which would
    override the level in the JSON line. Looking up ``sys.stdout`` on every write, like
    ``print`` does, keeps redirections (pytest's capsys) working.
    """

    def __init__(self) -> None:
        super().__init__(sys.stdout)
        self.setFormatter(AppFormatter())

    @property
    def stream(self) -> Any:
        return sys.__stdout__ if isinstance(sys.stdout, LoggingProxy) else sys.stdout

    @stream.setter
    def stream(self, value: Any) -> None:
        pass


def configure_app_logger() -> None:
    """Give the ``app`` logger its stdout handler and LOG_LEVEL (INFO when unset). Idempotent."""
    app_logger = logging.getLogger(APP_LOGGER)
    if not any(isinstance(handler, AppHandler) for handler in app_logger.handlers):
        app_logger.addHandler(AppHandler())
    app_logger.propagate = False
    level = min_log_level()
    app_logger.setLevel(logging.INFO if level is None else level)


_FORMATTERS: dict[LogFormat, type[logging.Formatter]] = {
    LogFormat.JSON: JsonFormatter,
    LogFormat.TEXT: TextFormatter,
}


def configure_logging() -> None:
    """Apply LOG_FORMAT and LOG_LEVEL to the app, root, uvicorn and Celery loggers.

    Safe to call repeatedly. uvicorn re-applies its own logging config after the app
    module is imported (``fastapi run``), so the app lifespan calls this again, and so
    does the Celery ``setup_logging`` signal after it set up the ``celery`` logger.
    """
    otel.check_dependencies()
    logging.captureWarnings = _capture_warnings  # ty: ignore[invalid-assignment]
    _capture_warnings(True)
    sys.excepthook = _exception_hook
    threading.excepthook = _thread_hook
    # StreamHandler.handleError otherwise dumps the original msg and args on stderr.
    logging.raiseExceptions = False
    configure_app_logger()
    root = logging.getLogger()
    level = min_log_level()

    if settings.log_format is not LogFormat.LEGACY:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(_FORMATTERS[settings.log_format]())
        for existing in root.handlers[:]:
            if not otel.is_export_handler(existing):
                root.removeHandler(existing)
        root.addHandler(handler)
        root.setLevel(logging.INFO if level is None else level)
        for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "celery", "celery.task", "celery.redirected"):
            framework_logger = logging.getLogger(name)
            framework_logger.handlers.clear()
            framework_logger.propagate = True

    else:
        if not any(isinstance(h, logging.StreamHandler) for h in root.handlers):
            root.addHandler(logging.StreamHandler(sys.stdout))
        for name in ("", *_FRAMEWORK_LOGGERS, "uvicorn.access", "celery.task", "celery.redirected"):
            for handler in logging.getLogger(name).handlers:
                if isinstance(handler, logging.StreamHandler) and not isinstance(handler.formatter, SafeFormatter):
                    current = handler.formatter
                    handler.setFormatter(
                        SafeFormatter(
                            "[%(asctime)s - %(name)s] (%(levelname)s) %(message)s", current.datefmt if current else None
                        )
                    )

    if level is not None:
        for name in ("", *_FRAMEWORK_LOGGERS):
            target = logging.getLogger(name)
            target.setLevel(level)
            # Records from loggers with a level of their own (httpx, httpcore) reach the
            # handlers without passing these loggers' level, so filter at the handlers too.
            for handler in target.handlers:
                handler.setLevel(level)

    # uvicorn and Celery replace the handlers of their loggers; put the export handler back.
    otel.attach_handler()
