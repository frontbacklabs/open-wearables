from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("open-wearables")
except PackageNotFoundError:  # package not installed (e.g. running from a bare checkout)
    __version__ = "unknown"

from app.models import *  # noqa: E402, F403
