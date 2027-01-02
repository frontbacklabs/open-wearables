"""Operator-only repair of historical Oura sleeps stored before whole-night replacement.

A re-sent session could append stages to an existing sleep. Rebuild a bounded, explicitly
identified set from complete sessions. Never infer deletion from a missing night. Use
the provider's read-side helpers only: its sync writer commits, emits events, writes
samples and reclassifies nearby naps. See the operator guide for the approval protocol.
"""

import json
from typing import Any

Item = dict[str, Any]


class SkipError(Exception):
    """Only fixed, public reason codes may reach the console."""


def require(condition: object, reason: str) -> None:
    if not condition:
        raise SkipError(reason)


def unique_fields(pairs: list[tuple[str, object]]) -> Item:
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate_field")
    return result


def encode(value: object) -> bytes:
    return json.dumps(value, default=str, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
