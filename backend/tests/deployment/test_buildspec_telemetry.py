"""Keep the anonymous telemetry opt-out in all three ECS task definitions."""

import re
from pathlib import Path

import pytest

BUILDSPEC_PATH = Path(__file__).resolve().parents[3] / "buildspec.yml"


def _assignment(text: str, name: str) -> str:
    match = re.search(rf'^\s*{name}="\$\((.*?)\)"$', text, re.MULTILINE | re.DOTALL)
    assert match, f"Missing {name} assignment in buildspec.yml"
    return match.group(1)


@pytest.mark.parametrize("service", ["BACKEND", "WORKER", "BEAT"])
def test_telemetry_disabled_in_task_environment(service: str) -> None:
    text = BUILDSPEC_PATH.read_text(encoding="utf-8")
    shared = _assignment(text, "SHARED_ENVIRONMENT")
    assert re.search(r'^\s*\{"name":"TELEMETRY_ENABLED","value":"false"\}', shared, re.MULTILINE)
    assert shared.count('"TELEMETRY_ENABLED"') == 1

    environment = _assignment(text, f"{service}_ENVIRONMENT")
    assert "'. + [" in environment
    assert environment.endswith('<<<"$SHARED_ENVIRONMENT"')
    assert "TELEMETRY_ENABLED" not in environment

    task = _assignment(text, f"{service}_TASK_DEFINITION")
    assert f'"${service}_ENVIRONMENT"' in task
