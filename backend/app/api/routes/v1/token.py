from typing import Annotated

from fastapi import APIRouter, Header, status

from app.database import DbSession
from app.schemas.auth import RefreshTokenRequest, TokenResponse
from app.services import refresh_token_service

router = APIRouter()


@router.post("/token/refresh")
def refresh_token(
    payload: RefreshTokenRequest,
    db: DbSession,
    idempotency_key: Annotated[
        str | None,
        Header(
            alias="Idempotency-Key",
            description=(
                "SDK only. Generate a fresh secret with at least 128 random bits (22–128 characters from "
                "A-Z, a-z, 0-9, _ and -). Save it before sending and reuse it only with the same refresh token "
                "to recover a lost response within 120 seconds by default. Malformed values are ignored."
            ),
        ),
    ] = None,
) -> TokenResponse:
    """Exchange refresh token for new access token.

    This endpoint accepts both SDK and Developer refresh tokens and returns
    a new access token of the same type. Implements refresh token rotation:
    the old refresh token is revoked and a new one is issued.

    Args:
        payload: Request containing the refresh token
        db: Database session

    Returns:
        TokenResponse with new access token and new refresh token

    Raises:
        401: If the refresh token is invalid or revoked
    """
    return refresh_token_service.refresh_token(db, payload.refresh_token, idempotency_key)


@router.post("/token/revoke", status_code=status.HTTP_204_NO_CONTENT)
def revoke_refresh_token(
    payload: RefreshTokenRequest,
    db: DbSession,
) -> None:
    """Revoke a refresh token.

    Use this endpoint to invalidate a refresh token, for example when
    logging out or when a token is compromised. This follows the OAuth 2.0
    Token Revocation specification (RFC 7009) which uses POST.

    Args:
        payload: Request containing the refresh token to revoke
        db: Database session

    Raises:
        404: If the refresh token is not found
    """
    refresh_token_service.revoke_token(db, payload.refresh_token)
