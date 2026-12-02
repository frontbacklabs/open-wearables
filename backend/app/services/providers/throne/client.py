"""Rate-limited Throne Personal API client.

The limiter is a Redis fixed-minute window keyed deployment-wide. Every process increments
the same key before a request, so workers and the API share the configured budget.
"""

import time
from contextlib import suppress
from typing import Any

import httpx

from app.integrations.redis_client import get_redis_client
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)

_RATE_LIMIT_SCRIPT = """
local count = redis.call('incr', KEYS[1])
if count == 1 then
  redis.call('expire', KEYS[1], 70)
end
return count
"""


class ThroneApiError(Exception):
    category = "api_error"

    def __init__(self, status_code: int | None = None) -> None:
        super().__init__(f"throne {self.category} (status {status_code})")
        self.status_code = status_code


class ThroneUnauthorizedError(ThroneApiError):
    category = "unauthenticated"


class ThroneRateLimitedError(ThroneApiError):
    category = "rate_limited"

    def __init__(self, retry_after: float | None = None) -> None:
        super().__init__(429)
        self.retry_after = retry_after


class ThroneInvalidArgumentError(ThroneApiError):
    category = "invalid_argument"


class ThroneUnavailableError(ThroneApiError):
    category = "unavailable"


class ThroneClient:
    def __init__(
        self, base_url: str, requests_per_minute: int, redis_client: Any = None, transport: Any = None
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.requests_per_minute = requests_per_minute
        self.redis = redis_client
        self.http = httpx.Client(transport=transport, timeout=30.0)

    def close(self) -> None:
        self.http.close()

    def _redis(self) -> Any:
        return self.redis if self.redis is not None else get_redis_client()

    def _acquire(self) -> None:
        """Take one shared fixed-window slot, waiting for the next window when exhausted."""
        while True:
            now = time.time()
            window = int(now // 60)
            key = f"throne:ratelimit:{window}"
            count = int(self._redis().eval(_RATE_LIMIT_SCRIPT, 1, key))
            if count <= self.requests_per_minute:
                return
            delay = max(1.0, 60 - (now - window * 60) + 0.05)
            time.sleep(delay)

    def _request(self, method: str, path: str, token: str, **kwargs: Any) -> httpx.Response:
        response: httpx.Response | None = None
        for attempt in range(3):
            self._acquire()
            try:
                response = self.http.request(
                    method, f"{self.base_url}{path}", headers={"Authorization": f"Bearer {token}"}, **kwargs
                )
            except httpx.HTTPError as e:
                if attempt == 2:
                    logger.warning("Throne request failed", category="network", status_code=None)
                    raise ThroneUnavailableError(None) from e
                time.sleep(0.25 * (2**attempt))
                continue
            if response.status_code < 500 or attempt == 2:
                break
            time.sleep(0.25 * (2**attempt))
        assert response is not None
        if response.status_code == 401:
            logger.warning("Throne request failed", category="unauthenticated", status_code=401)
            raise ThroneUnauthorizedError(401)
        if response.status_code == 429:
            retry_after = None
            with suppress(ValueError):
                retry_after = float(response.headers.get("Retry-After", ""))
            logger.warning("Throne request failed", category="rate_limited", status_code=429)
            raise ThroneRateLimitedError(retry_after)
        if response.status_code == 400:
            logger.warning("Throne request failed", category="invalid_argument", status_code=400)
            raise ThroneInvalidArgumentError(400)
        if response.status_code >= 400:
            logger.warning("Throne request failed", category="unavailable", status_code=response.status_code)
            raise ThroneUnavailableError(response.status_code)
        return response

    def get_me(self, token: str) -> dict[str, Any]:
        return self._request("GET", "/me", token).json()

    def list_sessions(
        self,
        token: str,
        *,
        start_after: str,
        start_before: str,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"startAfter": start_after, "startBefore": start_before, "pageSize": 200}
        if page_token:
            params["pageToken"] = page_token
        return self._request("GET", "/me/sessions", token, params=params).json()
