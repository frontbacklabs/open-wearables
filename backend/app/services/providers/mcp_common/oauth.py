from typing import Any
from urllib.parse import urlencode

import httpx

from app.schemas.auth import AuthenticationMethod
from app.schemas.model_crud.credentials import OAuthTokenResponse
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.utils.exceptions import (
    InvalidInputError,
    ProviderAuthRejectedError,
    ProviderError,
    provider_error_from_response,
)


class MCPOAuth(BaseOAuthTemplate):
    use_pkce = True
    auth_method = AuthenticationMethod.BODY
    issuer: str
    revoke_url: str
    resource: str | None = None

    def _build_auth_url(self, state: str) -> tuple[str, dict[str, Any]]:
        credentials = self.credentials
        if not credentials.client_id:
            raise InvalidInputError("Provider is not configured")
        verifier, challenge = self._generate_pkce_pair()
        query = urlencode(
            dict(
                response_type="code",
                client_id=credentials.client_id,
                redirect_uri=credentials.redirect_uri,
                state=state,
                scope=credentials.default_scope,
                resource=self.resource or self.api_base_url,
                code_challenge=challenge,
                code_challenge_method="S256",
            )
        )
        return f"{self.endpoints.authorize_url}?{query}", {"code_verifier": verifier}

    def _client_fields(self) -> dict[str, str]:
        credentials = self.credentials
        fields = {"client_id": credentials.client_id}
        if credentials.client_secret:
            fields["client_secret"] = credentials.client_secret
        return fields

    def _exchange_token(self, code: str, code_verifier: str | None) -> OAuthTokenResponse:
        if not code_verifier:
            raise InvalidInputError("Missing PKCE verifier")
        return self._token(
            grant_type="authorization_code",
            code=code,
            code_verifier=code_verifier,
            redirect_uri=self.credentials.redirect_uri,
        )

    def _request_refresh(self, user_id: str, refresh_token: str) -> OAuthTokenResponse:
        return self._token(grant_type="refresh_token", refresh_token=refresh_token)

    def _token(self, **grant: str) -> OAuthTokenResponse:
        # Keep upstream response bodies and validation errors out of logs and exception chains.
        try:
            response = httpx.post(
                self.endpoints.token_url,
                data={**grant, **self._client_fields(), "resource": self.resource or self.api_base_url},
                timeout=30,
            )
            if response.is_success:
                return OAuthTokenResponse.model_validate(response.json())
        except (httpx.HTTPError, ValueError):
            raise ProviderError(self.provider_name, "OAuth token request failed") from None
        if response.status_code in (400, 401):
            if "refresh_token" in grant:
                raise ProviderAuthRejectedError(self.provider_name)
            raise InvalidInputError("Authorization code rejected")
        raise provider_error_from_response(self.provider_name, response.status_code)

    def deregister_user(self, access_token: str, provider_user_id: str | None = None) -> None:
        try:
            response = httpx.post(
                self.revoke_url,
                data={**self._client_fields(), "token": access_token, "token_type_hint": "access_token"},
                timeout=30,
            )
            response.raise_for_status()
        except httpx.HTTPError:
            raise ProviderError(self.provider_name, "OAuth revocation failed") from None
