from app.config import settings
from app.schemas.enums import ProviderName
from app.schemas.model_crud.credentials import ProviderCredentials, ProviderEndpoints
from app.services.providers.mcp_common.oauth import MCPOAuth


class OrionSleepOAuth(MCPOAuth):
    issuer = "https://mcp.orionsleep.com"
    revoke_url = "https://mcp.orionsleep.com/oauth/token"

    @property
    def endpoints(self) -> ProviderEndpoints:
        return ProviderEndpoints(
            authorize_url="https://app.orionsleep.com/oauth/authorize",
            token_url="https://mcp.orionsleep.com/oauth/token",
        )

    @property
    def credentials(self) -> ProviderCredentials:
        secret = settings.orion_sleep_client_secret
        return ProviderCredentials(
            client_id=settings.orion_sleep_client_id or "",
            client_secret=secret.get_secret_value() if secret else "",
            redirect_uri=settings.oauth_redirect_uri(ProviderName.ORION_SLEEP),
            default_scope=settings.orion_sleep_default_scope,
        )
