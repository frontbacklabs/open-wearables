from unittest.mock import MagicMock, call

import psycopg.errors
import pytest
from pytest_mock import MockerFixture

from scripts.init import create_svix_db as script

CHECK = call("SELECT 1 FROM pg_database WHERE datname = 'svix'")
CREATE = call("CREATE DATABASE svix")


@pytest.fixture
def conn(mocker: MockerFixture) -> MagicMock:
    mocker.patch.object(script.settings, "outgoing_webhooks_enabled", True)
    return mocker.patch("psycopg.connect").return_value.__enter__.return_value


def test_existing_database_skips_create(conn: MagicMock, mocker: MockerFixture) -> None:
    logger = mocker.patch.object(script, "logger")
    conn.execute.return_value.fetchone.return_value = (1,)

    script.create_svix_db()

    assert conn.execute.call_args_list == [CHECK]
    logger.info.assert_called_once()
    logger.warning.assert_not_called()


def test_creates_missing_database(conn: MagicMock, mocker: MockerFixture) -> None:
    logger = mocker.patch.object(script, "logger")
    conn.execute.return_value.fetchone.return_value = None

    script.create_svix_db()

    assert conn.execute.call_args_list == [CHECK, CREATE]
    logger.info.assert_called_once_with("Created 'svix' database.")
    logger.warning.assert_not_called()


def test_missing_database_without_createdb_only_warns(conn: MagicMock, mocker: MockerFixture) -> None:
    logger = mocker.patch.object(script, "logger")
    cursor = MagicMock()
    cursor.fetchone.return_value = None
    conn.execute.side_effect = [cursor, psycopg.errors.InsufficientPrivilege()]

    script.create_svix_db()

    assert conn.execute.call_args_list == [CHECK, CREATE]
    logger.warning.assert_called_once()
    assert "'svix' database is missing" in logger.warning.call_args.args[0]
    assert "lacks CREATEDB" in logger.warning.call_args.args[0]
