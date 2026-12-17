from app.services.providers.base_strategy import BaseProviderStrategy, ProviderCapabilities, ProviderCoverage
from app.services.providers.coros.coverage import HEALTH_SCORES, SLEEP_FIELDS, TIMESERIES, WORKOUT_FIELDS
from app.services.providers.coros.data_247 import Coros247Data
from app.services.providers.coros.oauth import MCP_ENDPOINT, CorosOAuth
from app.services.providers.coros.workouts import CorosWorkouts


class CorosStrategy(BaseProviderStrategy):
    def __init__(self) -> None:
        super().__init__()
        self.oauth = CorosOAuth(self.user_repo, self.connection_repo, self.name, self.api_base_url)
        self.workouts = CorosWorkouts(self.workout_repo, self.connection_repo, self.name, self.api_base_url, self.oauth)
        self.data_247 = Coros247Data(self.name, self.api_base_url, self.oauth)

    @property
    def name(self) -> str:
        return "coros"

    @property
    def display_name(self) -> str:
        return "COROS"

    @property
    def api_base_url(self) -> str:
        return MCP_ENDPOINT

    @property
    def credentials_configured(self) -> bool:
        # RFC 7591 public clients use PKCE without a client secret.
        return bool(self.oauth and self.oauth.credentials.client_id)

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(rest_pull=True, max_historical_days=30)

    @property
    def coverage(self) -> ProviderCoverage:
        return ProviderCoverage(
            timeseries=TIMESERIES, workout_fields=WORKOUT_FIELDS, sleep_fields=SLEEP_FIELDS, health_scores=HEALTH_SCORES
        )
