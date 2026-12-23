from app.config import settings
from app.schemas.enums import ProviderName
from app.schemas.model_crud.credentials import ProviderCredentials, ProviderEndpoints
from app.services.providers.mcp_common.oauth import MCPOAuth

MCP_ENDPOINT = "https://mcp.coros.com/mcp"
RESOURCE = "https://mcpus.coros.com/mcp"


class CorosOAuth(MCPOAuth):
    resource = RESOURCE
    issuer = "https://mcpus.coros.com"
    introspection_url = "https://mcpus.coros.com/oauth2/introspect"
    revoke_url = "https://mcpus.coros.com/oauth2/revoke"

    @property
    def endpoints(self) -> ProviderEndpoints:
        return ProviderEndpoints(
            authorize_url="https://mcpus.coros.com/oauth2/authorize", token_url="https://mcpus.coros.com/oauth2/token"
        )

    @property
    def credentials(self) -> ProviderCredentials:
        secret = settings.coros_client_secret
        return ProviderCredentials(
            client_id=settings.coros_client_id or "",
            client_secret=secret.get_secret_value() if secret else "",
            redirect_uri=settings.oauth_redirect_uri(ProviderName.COROS),
            default_scope=settings.coros_default_scope,
        )
