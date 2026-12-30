"""Throne tokens once provider token encryption has started: Throne's own ciphertext is encrypted a second time."""

from datetime import datetime, timezone
from unittest.mock import patch

import httpx
import pytest
from sqlalchemy.orm import Session

from app.config import settings
from app.models import SeriesSample, UserConnection
from app.schemas.auth import ConnectionStatus
from app.services.providers.throne.api_key import decrypt_token as decrypt_throne_token
from app.services.providers.throne.api_key import encrypt_token as encrypt_throne_token
from app.services.providers.throne.data_247 import Throne247Data
from app.services.providers.throne.strategy import ThroneStrategy
from app.utils.exceptions import TokenDecryptionError
from app.utils.token_encryption import ENCRYPTED_PREFIX
from app.utils.token_encryption import decrypt_token as decrypt_stored_token
from tests.factories import UserFactory
from tests.providers.throne.conftest import TEST_TOKEN, list_response, session_json, wire_strategy
from tests.utils.provider_tokens import AFTER_ENCRYPTION, OTHER_SECRET_KEY, raw_tokens, upgraded_ago

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = datetime(2026, 1, 20, tzinfo=timezone.utc)


def throne_api(request: httpx.Request) -> httpx.Response:
    if request.headers["Authorization"] != f"Bearer {TEST_TOKEN}":
        return httpx.Response(401, json={"code": "UNAUTHENTICATED"})
    if request.url.path.endswith("/me"):
        return httpx.Response(200, json={"id": "throne-user-1", "created": "2026-01-01T00:00:00"})
    return list_response([session_json()])


@pytest.fixture
def connection(db: Session, strategy: ThroneStrategy) -> UserConnection:
    """Connected with an API key after encryption started."""
    upgraded_ago(db, AFTER_ENCRYPTION)
    wire_strategy(strategy, throne_api, [])
    connected = strategy.connect_with_api_key(db, UserFactory().id, TEST_TOKEN)
    # A worker reads the row afresh.
    db.expire_all()
    return connected


def data_247(strategy: ThroneStrategy) -> Throne247Data:
    assert isinstance(strategy.data_247, Throne247Data)
    return strategy.data_247


def test_connect_and_sync_round_trip(db: Session, strategy: ThroneStrategy, connection: UserConnection) -> None:
    stored, _ = raw_tokens(db, connection.id)
    assert stored is not None
    assert stored.startswith(ENCRYPTED_PREFIX)
    inner = decrypt_stored_token(stored)
    assert inner != TEST_TOKEN
    assert decrypt_throne_token(inner) == TEST_TOKEN

    result = data_247(strategy).load_and_save_all(
        db, connection.user_id, start_time=START, end_time=END, is_first_sync=True
    )

    assert result.rows_written == 6
    assert db.query(SeriesSample).count() == 6
    db.refresh(connection)
    assert connection.status == ConnectionStatus.ACTIVE


def test_an_unchanged_credential_is_recognised(
    db: Session, strategy: ThroneStrategy, connection: UserConnection
) -> None:
    ciphertext = connection.access_token
    assert ciphertext is not None
    before = raw_tokens(db, connection.id)
    # Stored again, the same credential gets another outer ciphertext.
    connection.access_token = None
    db.flush()
    connection.access_token = ciphertext
    db.commit()
    assert raw_tokens(db, connection.id) != before

    unchanged = data_247(strategy)._unchanged_connection(db, connection.user_id, ciphertext)
    assert unchanged is not None
    assert unchanged.id == connection.id

    connection.access_token = encrypt_throne_token("thr_pat_live_TESTONLY_rotated")
    db.commit()
    assert data_247(strategy)._unchanged_connection(db, connection.user_id, ciphertext) is None


def test_a_wrong_secret_key_fails_the_sync_without_revoking(
    db: Session, strategy: ThroneStrategy, connection: UserConnection
) -> None:
    stored = raw_tokens(db, connection.id)

    with patch.object(settings, "secret_key", OTHER_SECRET_KEY), pytest.raises(TokenDecryptionError):
        data_247(strategy).load_and_save_all(db, connection.user_id, start_time=START, end_time=END, is_first_sync=True)

    db.expire_all()
    assert connection.status == ConnectionStatus.ACTIVE
    assert raw_tokens(db, connection.id) == stored
