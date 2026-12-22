"""Streamable HTTP needs response headers and an incremental SSE reader, unlike REST JSON."""

import json
import time
from typing import Any

import httpx

from app.config import settings
from app.database import DbSession
from app.integrations.redis_client import get_redis_client
from app.schemas.enums.provider import PURGE_ON_REVOKE  # fork-provider: coros
from app.services.providers import api_client
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.services.raw_payload_storage import store_raw_payload
from app.utils.exceptions import ProviderAuthRejectedError, ProviderError, provider_error_from_response

Json = dict[str, Any]


def _throttle(provider: str, user_id: str, interval_ms: int = 1250) -> None:
    # One slot per interval shared across workers, including retries and handshake.
    redis = get_redis_client()
    key = f"mcp:slot:{provider}:{user_id}"
    while not redis.set(key, "1", nx=True, px=interval_ms):
        time.sleep(interval_ms / 1000)


def _read(response: httpx.Response, request_id: int) -> Json:
    if response.headers.get("content-type", "").startswith("text/event-stream"):
        lines: list[str] = []
        for line in response.iter_lines():
            if line.startswith("data:"):
                lines.append(line[5:].lstrip())
            elif not line and lines:
                data = "\n".join(lines)
                lines.clear()
                if data:
                    event = json.loads(data)
                    if isinstance(event, dict) and event.get("id") == request_id:
                        return event
        raise ValueError
    response.read()
    body = response.json()
    if not isinstance(body, dict) or body.get("id") != request_id:
        raise ValueError
    return body


class MCPClient:
    interval_ms = 1250

    def decode_text(self, content: list[Json]) -> Json:
        return json.loads(next(item["text"] for item in content if item["type"] == "text"))

    def __init__(self, db: DbSession, user_id: str, oauth: BaseOAuthTemplate, allowed: frozenset[str]):
        self.db = db
        self.user_id = user_id
        self.oauth = oauth
        self.allowed = allowed
        self.provider = oauth.provider_name
        self.headers = {"Accept": "application/json, text/event-stream"}
        self.request_id = 0

    def call(self, name: str, **arguments: Any) -> Json:
        if name not in self.allowed:
            raise ProviderError(self.provider, "MCP tool is not allowed")
        try:
            if not self.request_id:
                info = self._post(
                    "initialize",
                    {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {},
                        "clientInfo": {"name": "Ren", "version": "1.0"},
                    },
                )
                self.headers["MCP-Protocol-Version"] = info["protocolVersion"]
                self._post("notifications/initialized", {}, notification=True)
            result = self._post("tools/call", {"name": name, "arguments": arguments})
            if result.get("isError"):
                raise ProviderError(self.provider, "MCP tool failed")
            payload = result.get("structuredContent")
            if payload is None:
                payload = self.decode_text(result["content"])
            if not isinstance(payload, dict):
                raise ValueError
        except (httpx.HTTPError, ValueError, KeyError, StopIteration, TypeError):
            raise ProviderError(self.provider, "MCP request or response failed") from None
        # The optional "log" backend prints the complete health payload.
        if settings.raw_payload_storage == "s3" and self.provider not in PURGE_ON_REVOKE:  # fork-provider: coros
            store_raw_payload(
                source="api_response", provider=self.provider, payload=payload, user_id=self.user_id, trace_id=name
            )
        return payload

    def _post(self, method: str, params: Json, *, notification: bool = False) -> Json:
        body: Json = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notification:
            self.request_id += 1
            body["id"] = self.request_id
        auth = (self.db, self.user_id, self.provider, self.oauth.connection_repo, self.oauth)
        token = api_client.get_valid_token(*auth)
        refreshed = False
        retries = 0
        while True:
            _throttle(self.provider, self.user_id, self.interval_ms)
            with httpx.stream(
                "POST",
                self.oauth.api_base_url,
                json=body,
                headers={**self.headers, "Authorization": f"Bearer {token}"},
                timeout=settings.provider_request_timeout_seconds,
            ) as response:
                status = response.status_code
                if response.is_success:
                    if notification:
                        return {}
                    message = _read(response, self.request_id)
                    if "error" in message or not isinstance(message.get("result"), dict):
                        raise ProviderError(self.provider, "MCP protocol error")
                    if method == "initialize" and "Mcp-Session-Id" in response.headers:
                        self.headers["Mcp-Session-Id"] = response.headers["Mcp-Session-Id"]
                    return message["result"]
                delay = api_client._parse_retry_after(response.headers.get("Retry-After"))
            if status == 401 and not refreshed:
                replacement = api_client._reload_token_after_401(*auth, token)
                if not replacement:
                    raise ProviderAuthRejectedError(self.provider)
                token = replacement
                refreshed = True
            elif status == 429 and retries < 3 and (delay is None or delay <= 120):
                time.sleep(delay if delay is not None else 15 * 2**retries)
                retries += 1
            else:
                raise provider_error_from_response(self.provider, status, retry_after=delay)
