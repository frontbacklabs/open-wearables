from app.services.providers.base_strategy import BaseProviderStrategy, ProviderCapabilities, ProviderCoverage
from app.services.providers.eight_sleep.coverage import HEALTH_SCORES, SLEEP_FIELDS, TIMESERIES, WORKOUT_FIELDS
from app.services.providers.eight_sleep.data_247 import EightSleep247Data
from app.services.providers.eight_sleep.oauth import EightSleepOAuth


class EightSleepStrategy(BaseProviderStrategy):
    def __init__(self) -> None:
        super().__init__()
        self.oauth = EightSleepOAuth(self.user_repo, self.connection_repo, self.name, self.api_base_url)
        self.data_247 = EightSleep247Data(self.name, self.api_base_url, self.oauth)

    @property
    def name(self) -> str:
        return "eight_sleep"

    @property
    def display_name(self) -> str:
        return "Eight Sleep"

    @property
    def api_base_url(self) -> str:
        return "https://public-api.8slp.net/mcp"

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
