from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
import respx
from pydantic import SecretStr

from app.api.routes.v1.oauth import oauth_callback
from app.config import settings
from app.services.providers.factory import ProviderFactory
from app.services.providers.mcp_common.oauth import MCPOAuth
from app.utils.exceptions import InvalidInputError


@pytest.mark.parametrize(("slug", "scope"), [("eight_sleep", "read_sleep read_device"), ("orion_sleep", "orion:mcp")])
@pytest.mark.parametrize("confidential", [True, False])
def test_oauth(
    slug: str, scope: str, confidential: bool, monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter
) -> None:
    strategy = ProviderFactory().get_provider(slug)
    oauth = strategy.oauth
    assert isinstance(oauth, MCPOAuth)
    monkeypatch.setattr(settings, slug + "_client_id", None)
    assert not strategy.credentials_configured
    with pytest.raises(InvalidInputError):
        oauth._build_auth_url("state")
    monkeypatch.setattr(settings, slug + "_client_id", "example")
    monkeypatch.setattr(settings, slug + "_client_secret", SecretStr("fixture") if confidential else None)
    assert strategy.credentials_configured
    url, pkce = oauth._build_auth_url("state")
    query = parse_qs(urlsplit(url).query)
    assert query["scope"] == [scope]
    assert query["code_challenge_method"] == ["S256"]
    assert query["code_challenge"]
    assert query["resource"] == [strategy.api_base_url]
    assert query["redirect_uri"][0].endswith(f"/api/v1/oauth/{slug}/callback")
    route = respx_mock.post(oauth.endpoints.token_url).respond(
        200, json={"access_token": "mock", "token_type": "Bearer", "expires_in": 3600}
    )
    token = oauth._exchange_token("code", pkce["code_verifier"])
    assert oauth._get_provider_user_info(token, "test") == {"user_id": None, "username": None}
    oauth._request_refresh("test", "mock")
    for call, grant in zip(route.calls, ["authorization_code", "refresh_token"], strict=True):
        fields = parse_qs(call.request.content.decode())
        assert fields["grant_type"] == [grant]
        assert fields["resource"] == [strategy.api_base_url]
        assert ("client_secret" in fields) == confidential
        if grant == "authorization_code":
            assert fields["code_verifier"] == [pkce["code_verifier"]]
    revoke = respx_mock.post(oauth.revoke_url).respond(200)
    oauth.deregister_user("mock")
    assert revoke.called
    with patch.object(MCPOAuth, "peek_state", return_value=None), patch.object(MCPOAuth, "handle_callback") as callback:
        response = oauth_callback(slug, MagicMock(), code="code", state="state", iss="https://example.test")
        assert "Invalid+OAuth+issuer" in response.headers["location"]
        callback.assert_not_called()
