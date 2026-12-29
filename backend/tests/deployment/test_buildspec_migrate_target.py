"""A manual downgrade names its target: ``-1`` fails while the head is a merge revision (AGENTS.md rule 52)."""

import re
import shutil
import subprocess
from pathlib import Path

import pytest

BUILDSPEC_PATH = Path(__file__).resolve().parents[3] / "buildspec.migrate.yml"


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize(
    ("direction", "target", "expected"),
    [
        ("upgrade", "", "head"),
        ("upgrade", "abc123", "abc123"),
        ("downgrade", "abc123@def456", "abc123@def456"),
        ("downgrade", "", None),
        ("sideways", "head", None),
    ],
)
def test_migration_target(direction: str, target: str, expected: str | None) -> None:
    text = BUILDSPEC_PATH.read_text(encoding="utf-8")
    case = re.search(r'^        case "\$MIGRATION_DIRECTION" in\n.*?^        esac\n', text, re.MULTILINE | re.DOTALL)
    assert case, "target selection missing from buildspec.migrate.yml"
    result = subprocess.run(
        ["bash", "-c", f'set -euo pipefail\n{case.group()}printf %s "$target"'],
        env={"MIGRATION_DIRECTION": direction, "MIGRATION_TARGET": target},
        capture_output=True,
        text=True,
    )
    assert (result.stdout if result.returncode == 0 else None) == expected
