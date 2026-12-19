from enum import StrEnum


class ConnectionStatus(StrEnum):
    """Status of a user connection to a provider."""

    ACTIVE = "active"
    REVOKED = "revoked"
    EXPIRED = "expired"


# begin fork: withings-plus-required
class ConnectionSyncIssue(StrEnum):
    WITHINGS_PLUS_REQUIRED = "withings_plus_required"


# end fork: withings-plus-required
