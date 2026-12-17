import json
from unittest.mock import MagicMock, patch

import httpx
import pytest
import respx

from app.services.providers.mcp_common import client
from app.utils.exceptions import ProviderError
from scripts.register_mcp_oauth_client import SERVERS, register


def test_handshake_refresh_and_backoff(respx_mock: respx.MockRouter) -> None:
    oauth = MagicMock(provider_name="eight_sleep", api_base_url="https://example.test/mcp")
    rpc = client.MCPClient(MagicMock(), "test", oauth, frozenset({"read"}))
    route = respx_mock.post(oauth.api_base_url).mock(
        side_effect=[
            httpx.Response(401),
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(
                200, json={"id": 1, "result": {"protocolVersion": "2025-06-18"}}, headers={"Mcp-Session-Id": "sid"}
            ),
            httpx.Response(202),
            httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                text=': heartbeat\n\ndata: {"id":2,"result":{"content":[{"type":"text","text":"{}"}]}}\n\n',
            ),
            httpx.Response(200, json={"id": 3, "result": {"structuredContent": {"ok": True}, "content": []}}),
            httpx.Response(200, json={"id": 4, "result": {"isError": True}}),
        ]
    )
    with (
        patch.object(client.api_client, "get_valid_token", return_value="fixture"),
        patch.object(client.api_client, "_reload_token_after_401", return_value="replacement") as refresh,
        patch.object(client, "_throttle") as throttle,
        patch.object(client.time, "sleep") as sleep,
    ):
        assert rpc.call("read") == {}
        assert rpc.call("read") == {"ok": True}
        with pytest.raises(ProviderError):
            rpc.call("read")
    refresh.assert_called_once()
    sleep.assert_called_once_with(7)
    assert throttle.call_count == 7
    assert route.calls[2].request.headers["Authorization"] == "Bearer replacement"
    assert [json.loads(c.request.content)["method"] for c in route.calls[2:5]] == [
        "initialize",
        "notifications/initialized",
        "tools/call",
    ]
    for call in route.calls[3:]:
        assert call.request.headers["Mcp-Session-Id"] == "sid"


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("fallback", [False, True])
def test_registration(respx_mock: respx.MockRouter, provider: str, fallback: bool) -> None:
    url, scope = SERVERS[provider]
    replies = [httpx.Response(400)] if fallback else []
    route = respx_mock.post(url).mock(
        side_effect=[*replies, httpx.Response(201, json={"client_id": "example", "client_secret": "fixture"})]
    )
    redirect = f"https://example.test/api/v1/oauth/{provider}/callback"
    assert register(provider, redirect) == {"client_id": "example", "client_secret": "" if fallback else "fixture"}
    for index, call in enumerate(route.calls):
        assert json.loads(call.request.content) == dict(
            client_name="Ren",
            redirect_uris=[redirect],
            grant_types=["authorization_code", "refresh_token"],
            response_types=["code"],
            scope=scope,
            token_endpoint_auth_method="none" if index else "client_secret_post",
        )


def test_worker_shared_throttle() -> None:
    with patch.object(client, "get_redis_client") as redis, patch.object(client.time, "sleep") as sleep:
        redis.return_value.set.side_effect = [False, True]
        client._throttle("orion_sleep", "test")
        sleep.assert_called_once_with(1.25)
        redis.return_value.set.assert_called_with("mcp:slot:orion_sleep:test", "1", nx=True, px=1250)
