"""Run with python -m scripts.oura_sleep_repair [--discover | --dry-run | --apply | --undo]."""

import json
import logging
import os
import stat
import sys

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy.exc import DBAPIError

from scripts.oura_sleep_repair import Item, SkipError, encode, require, unique_fields

BACKUP = "recovery.fernet"
LIMIT = 16 * 1024 * 1024
GENERIC_FAILURE = "invalid_input_or_operation_failed"


def _private(fd: int) -> None:
    info = os.fstat(fd)
    require(os.geteuid() == info.st_uid and not info.st_mode & 0o077, "unsafe_permissions")


def read(directory: int, name: str, limit: int) -> bytes:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        _private(fd)
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "unsafe_file")
        data = stream.read(limit + 1)
        require(len(data) <= limit, "oversize_file")
        return data


def create_private(directory: int, name: str, data: bytes) -> None:
    try:
        fd = os.open(name, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_EXCL, 0o600, dir_fd=directory)
    except FileExistsError as error:
        raise SkipError("output_exists") from error
    with os.fdopen(fd, "wb") as stream:
        _private(fd)
        stream.write(data)
        stream.flush()
        os.fsync(fd)
    os.fsync(directory)


def save(directory: int, cipher: Fernet, receipt: Item) -> None:
    plain = encode(receipt)
    ciphertext = cipher.encrypt(plain)
    require(len(ciphertext) <= LIMIT, "oversize_backup")
    create_private(directory, BACKUP, ciphertext)
    require(cipher.decrypt(read(directory, BACKUP, LIMIT)) == plain, "backup_failed")


def run(directory: int, args: list[str]) -> Item:
    # Keep settings validation and driver initialization inside the sanitized error boundary.
    from app.database import SessionLocal
    from scripts.oura_sleep_repair.source import Scope, Selection
    from scripts.oura_sleep_repair.transaction import discover, execute, preview

    require(args in ([], ["--discover"], ["--dry-run"], ["--apply"], ["--undo"]), "invalid_mode")
    _private(directory)
    request = json.loads(read(directory, "request.json", 32768), object_pairs_hook=unique_fields)
    if args == ["--discover"]:
        require(set(request) == {"selection"}, "invalid_request")
        selection = Selection.model_validate_json(encode(request["selection"]), strict=True)
        with SessionLocal() as db:
            result, candidates = discover(db, selection)
        if candidates is not None:
            create_private(directory, "candidates.json", encode(candidates))
        return result
    require(set(request) in ({"scope"}, {"scope", "approval"}), "invalid_request")
    scope = Scope.model_validate_json(encode(request["scope"]), strict=True)
    scope.check()
    with SessionLocal() as db:
        if not args or args == ["--dry-run"]:
            return preview(db, scope)
        require("approval" in request, "approval_required")
        try:
            cipher = Fernet(os.environ["OW_REPAIR_KEY"].encode("ascii"))
        except (KeyError, ValueError) as error:
            raise SkipError("invalid_recovery_key") from error
        if args == ["--apply"]:
            execute(db, scope, request["approval"], lambda data: save(directory, cipher, data), None)
            return {"applied": True}
        receipt = json.loads(cipher.decrypt(read(directory, BACKUP, LIMIT)))
        require(isinstance(receipt, dict), "invalid_receipt")
        execute(db, scope, request["approval"], None, receipt)
        return {"undone": True}


def main() -> int:
    try:
        directory = os.open(os.environ["OW_REPAIR_DIR"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            result = run(directory, sys.argv[1:])
        finally:
            os.close(directory)
        print(json.dumps(result, sort_keys=True))
        return 0
    except SkipError as error:
        reason = str(error)
    except InvalidToken:
        reason = "invalid_receipt"
    except TimeoutError:
        reason = "lock_or_timeout"
    except DBAPIError as error:
        sqlstate = getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", None)
        reason = "lock_or_timeout" if sqlstate in ("55P03", "57014") else GENERIC_FAILURE
    except Exception:
        reason = GENERIC_FAILURE
    print(json.dumps({"skipped": 1, "reason": reason}))
    return 1


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    sys.exit(main())
