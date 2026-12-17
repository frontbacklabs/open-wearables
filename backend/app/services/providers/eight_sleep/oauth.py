from app.config import settings
from app.schemas.enums import ProviderName
from app.schemas.model_crud.credentials import ProviderCredentials, ProviderEndpoints
from app.services.providers.mcp_common.oauth import MCPOAuth


class EightSleepOAuth(MCPOAuth):
    issuer = "https://auth-api.8slp.net"
    revoke_url = "https://auth-api.8slp.net/v1/revoke"

    @property
    def endpoints(self) -> ProviderEndpoints:
        return ProviderEndpoints(
            authorize_url="https://auth-api.8slp.net/v1/ui/authorize", token_url="https://auth-api.8slp.net/v1/tokens"
        )

    @property
    def credentials(self) -> ProviderCredentials:
        secret = settings.eight_sleep_client_secret
        return ProviderCredentials(
            client_id=settings.eight_sleep_client_id or "",
            client_secret=secret.get_secret_value() if secret else "",
            redirect_uri=settings.oauth_redirect_uri(ProviderName.EIGHT_SLEEP),
            default_scope=settings.eight_sleep_default_scope,
        )
