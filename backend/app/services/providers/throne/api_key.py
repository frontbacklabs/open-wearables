"""Throne personal-token encryption helpers."""

from cryptography.fernet import Fernet

from app.config import settings
from app.utils.exceptions import ConfigurationError
from app.utils.structured_logging import get_logger

logger = get_logger(__name__)


def throne_cipher() -> Fernet:
    """Cipher for tokens at rest, or a configuration error that disables only Throne."""
    secret = settings.throne_token_encryption_key.get_secret_value() if settings.throne_token_encryption_key else ""
    if not secret:
        logger.warning("throne disabled: key missing")
        raise ConfigurationError("Throne provider is not configured")
    try:
        return Fernet(secret.encode())
    except (TypeError, ValueError) as e:
        logger.warning("throne disabled: key invalid")
        raise ConfigurationError("Throne provider is not configured") from e


def encrypt_token(token: str) -> str:
    return throne_cipher().encrypt(token.encode()).decode()


def decrypt_token(ciphertext: str) -> str:
    try:
        return throne_cipher().decrypt(ciphertext.encode()).decode()
    except Exception as e:
        # Never include ciphertext or plaintext in this error. A bad key or corrupted row
        # makes the stored credential unusable and is handled like an unavailable token.
        raise ConfigurationError("Throne token cannot be decrypted") from e
