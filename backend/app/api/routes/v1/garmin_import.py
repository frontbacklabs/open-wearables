"""Garmin account export import for trusted servers that hold an API key.

The provider webhook URL carries a callback token that belongs to Garmin alone, so a server
importing a user's own account export sends the records here instead.
"""

from typing import Any

from fastapi import APIRouter, HTTPException, status

from app.database import DbSession
from app.services import ApiKeyDep
from app.services.providers.factory import ProviderFactory
from app.services.providers.garmin.webhook_handler import EXPORT_IMPORT_TYPES
from app.services.providers.templates.base_webhook_handler import BaseWebhookHandler

router = APIRouter()

_factory = ProviderFactory()


def _get_garmin_handler() -> BaseWebhookHandler:
    strategy = _factory.get_provider("garmin")
    if strategy.webhooks is None:
        raise RuntimeError("Garmin webhook handler not initialised")
    return strategy.webhooks


@router.post("/garmin/import", status_code=status.HTTP_202_ACCEPTED)
def import_garmin_export(
    payload: dict[str, list[dict[str, Any]]],
    db: DbSession,
    _api_key: ApiKeyDep,
) -> dict[str, Any]:
    """Queue records from a user's Garmin account export for the same processing as a Garmin push.

    The body has the shape of a Garmin push: lists of records under their data type, each record
    with the Garmin `userId`. A body with any unsupported data type is rejected as a whole.
    """
    if not payload.keys() <= EXPORT_IMPORT_TYPES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="The body contains a data type that cannot be imported",
        )
    return _get_garmin_handler().dispatch(db, payload)
