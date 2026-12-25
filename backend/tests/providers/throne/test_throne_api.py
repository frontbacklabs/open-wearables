"""Throne connect and disconnect over HTTP: what is left of the saved token afterwards."""

from collections.abc import Callable

import httpx
import pytest
from fastapi.testclient import TestClient
from pytest_mock import MockerFixture
from sqlalchemy.orm import Session

from app.models import DataSource, User, UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.services.providers.throne.strategy import ThroneStrategy
from tests.factories import ApiKeyFactory, DataSourceFactory, UserFactory
from tests.providers.throne.conftest import TEST_TOKEN, wire_strategy
from tests.utils import api_key_headers


@pytest.fixture
def headers(db: Session) -> dict[str, str]:
    return api_key_headers(ApiKeyFactory().plain_key)


@pytest.fixture
def connect(
    client: TestClient, headers: dict[str, str], strategy: ThroneStrategy, mocker: MockerFixture
) -> Callable[[User], httpx.Response]:
    """Connect a user over HTTP; every user gets the same Throne account."""
    profile = {"id": "throne-user-1", "firstName": "Never", "lastName": "Stored", "created": "2026-01-01T00:00:00"}
    wire_strategy(strategy, lambda request: httpx.Response(200, json=profile), [])
    mocker.patch("app.api.routes.v1.connections.factory.get_provider", return_value=strategy)
    mocker.patch("app.integrations.celery.tasks.sync_vendor_data.delay")

    def post(user: User) -> httpx.Response:
        return client.post(f"/api/v1/users/{user.id}/connections/throne", json={"api_key": TEST_TOKEN}, headers=headers)

    return post


@pytest.mark.parametrize(
    ("path_suffix", "remaining_sources"),
    [pytest.param("", 1, id="keep-data"), pytest.param("/data", 0, id="delete-data")],
)
def test_disconnect_deletes_the_saved_token(
    client: TestClient,
    db: Session,
    headers: dict[str, str],
    connect: Callable[[User], httpx.Response],
    path_suffix: str,
    remaining_sources: int,
) -> None:
    user = UserFactory()
    assert connect(user).status_code == 201
    DataSourceFactory(user=user, provider="throne")
    connection = db.query(UserConnection).filter_by(user_id=user.id, provider="throne").one()
    # Compared outside the assert, so a failure never prints the stored value.
    token_saved = connection.access_token is not None
    assert token_saved

    response = client.delete(f"/api/v1/users/{user.id}/connections/throne{path_suffix}", headers=headers)

    assert response.status_code == 204
    db.expire_all()
    connection = db.query(UserConnection).filter_by(user_id=user.id, provider="throne").one()
    assert connection.status == ConnectionStatus.REVOKED
    left_over = [
        field
        for field in ("access_token", "refresh_token", "token_expires_at")
        if getattr(connection, field) is not None
    ]
    assert left_over == []
    sources = db.query(DataSource).filter_by(user_id=user.id, provider=ProviderName.THRONE).count()
    assert sources == remaining_sources


def test_same_throne_account_on_a_second_user_is_a_409(db: Session, connect: Callable[[User], httpx.Response]) -> None:
    first, second = UserFactory(), UserFactory()
    assert connect(first).status_code == 201

    response = connect(second)

    assert response.status_code == 409
    token_echoed = TEST_TOKEN in response.text
    assert not token_echoed
    db.expire_all()
    assert db.query(UserConnection).filter_by(user_id=second.id).count() == 0
    connection = db.query(UserConnection).filter_by(user_id=first.id, provider="throne").one()
    assert connection.status == ConnectionStatus.ACTIVE
    token_saved = connection.access_token is not None
    assert token_saved
