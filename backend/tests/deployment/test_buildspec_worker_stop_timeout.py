"""Pin the worker's shutdown time so a deploy lets running tasks finish.

Runs register_task_definition from buildspec.yml with a stub `aws`, for a family that
already exists and for a first deploy, and reads the task definition it would register.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

BUILDSPEC_PATH = Path(__file__).resolve().parents[3] / "buildspec.yml"

_AWS_STUB = """
aws() {
  if [[ "$2" == "describe-task-definition" ]]; then
    [[ -n "$CURRENT" ]] || return 1
    printf '%s' "$CURRENT"
    return
  fi
  local argument
  for argument in "$@"; do
    [[ "$argument" == file://* ]] && cat "${argument#file://}"
  done
  return 0
}
ECS_TASK_EXECUTION_ROLE_ARN=execution ECS_TASK_ARCHITECTURE=ARM64 DEPLOY_REGION=us-east-1
ECS_TASK_CPU=512 ECS_TASK_MEMORY=1024
"""


def _registered_container(stop_timeout: str | None, current_stop_timeout: int | None, exists: bool) -> dict:
    text = BUILDSPEC_PATH.read_text(encoding="utf-8")
    function = re.search(r"^        register_task_definition\(\) \{\n.*?^        \}\n", text, re.MULTILINE | re.DOTALL)
    assert function, "register_task_definition missing from buildspec.yml"

    container: dict = {"name": "app", "environment": [], "secrets": []}
    if current_stop_timeout is not None:
        container["stopTimeout"] = current_stop_timeout
    current = json.dumps({"family": "app", "containerDefinitions": [container]}) if exists else ""

    arguments = ["app", "app", "image", "role", "logs", "8000", "", "[]", "[]", '["celery"]', "1024", "8192"]
    if stop_timeout is not None:
        arguments.append(stop_timeout)
    result = subprocess.run(
        ["bash", "-c", f'set -euo pipefail\n{_AWS_STUB}\n{function.group(0)}\nregister_task_definition "$@"', "bash"]
        + arguments,
        capture_output=True,
        text=True,
        check=True,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin:/opt/homebrew/bin", "CURRENT": current},
    )
    return json.loads(result.stdout)["containerDefinitions"][0]


@pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")
@pytest.mark.parametrize("exists", [True, False])
def test_stop_timeout_reaches_the_task_definition(exists: bool) -> None:
    assert _registered_container("120", None, exists)["stopTimeout"] == 120


@pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")
@pytest.mark.parametrize("exists", [True, False])
def test_services_without_a_stop_timeout_keep_the_ecs_default(exists: bool) -> None:
    assert "stopTimeout" not in _registered_container(None, 90, exists)


def test_only_the_worker_sets_a_stop_timeout() -> None:
    text = BUILDSPEC_PATH.read_text(encoding="utf-8")
    assert re.findall(r"^\s*WORKER_STOP_TIMEOUT=(\d+)$", text, re.MULTILINE) == ["120"]

    calls = re.findall(r'^\s*(\w+)_TASK_DEFINITION="\$\((register_task_definition .*?)\)"$', text, re.M | re.S)
    assert {"BACKEND", "WORKER", "BEAT", "FRONTEND"} <= {name for name, _ in calls}
    assert [name for name, call in calls if "STOP_TIMEOUT" in call] == ["WORKER"]
    worker_call = dict(calls)["WORKER"]
    assert worker_call.endswith('"$WORKER_TASK_CPU" "$WORKER_TASK_MEMORY" "$WORKER_STOP_TIMEOUT"')
