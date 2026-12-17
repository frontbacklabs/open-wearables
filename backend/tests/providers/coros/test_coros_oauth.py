from urllib.parse import parse_qs, urlsplit

import pytest
import respx
from pydantic import SecretStr

from app.config import settings
from app.services.providers.coros.oauth import CorosOAuth
from app.services.providers.coros.strategy import CorosStrategy
from scripts.register_mcp_oauth_client import SERVERS


@pytest.mark.parametrize("confidential", [True, False])
def test_resource_and_rotation(
    monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter, confidential: bool
) -> None:
    strategy = CorosStrategy()
    oauth = strategy.oauth
    assert isinstance(oauth, CorosOAuth)
    monkeypatch.setattr(settings, "coros_client_id", None)
    assert not strategy.credentials_configured
    monkeypatch.setattr(settings, "coros_client_id", "fixture")
    monkeypatch.setattr(settings, "coros_client_secret", SecretStr("mock") if confidential else None)
    assert strategy.credentials_configured
    url, pkce = oauth._build_auth_url("state")
    assert url.startswith("https://mcpus.coros.com/oauth2/authorize?")
    query = parse_qs(urlsplit(url).query)
    assert query["scope"] == ["mcp.tools offline_access"]
    assert query["code_challenge_method"] == ["S256"]
    assert query["redirect_uri"][0].endswith("/api/v1/oauth/coros/callback")
    assert query["resource"] == ["https://mcpus.coros.com/mcp"]
    assert SERVERS["coros"] == ("https://mcpus.coros.com/connect/register", query["scope"][0])
    route = respx_mock.post("https://mcpus.coros.com/oauth2/token").respond(
        200, json={"access_token": "mock", "token_type": "Bearer", "expires_in": 2592000, "refresh_token": "rotated"}
    )
    token = oauth._exchange_token("code", pkce["code_verifier"])
    assert oauth._get_provider_user_info(token, "test") == {"user_id": None, "username": None}
    assert oauth._request_refresh("test", "old").refresh_token == "rotated"
    for call in route.calls:
        fields = parse_qs(call.request.content.decode())
        assert fields["resource"] == query["resource"]
        assert ("client_secret" in fields) == confidential
    revoke = respx_mock.post("https://mcpus.coros.com/oauth2/revoke").respond(200)
    oauth.deregister_user("mock")
    assert revoke.called
