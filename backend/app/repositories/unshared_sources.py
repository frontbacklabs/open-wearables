"""Ren attributes and erases a summary's values by its named provider."""

from app.schemas.enums import ProviderName

UNSHARED_PROVIDERS = frozenset({ProviderName.COROS.value})


def sharing_group(provider: str | None) -> str | None:
    """Each isolated provider shares only with itself. All others share one group."""
    return provider if provider in UNSHARED_PROVIDERS else None
