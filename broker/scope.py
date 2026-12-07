"""Subscription scope normalization and matching.

A scope is intentionally small and explicit:

* ``channels``: exact channel names.  The special value ``"*"`` means every
  channel.
* ``prefixes``: channel-name prefixes, useful for families such as
  ``"build."``.

Scope history is append-only.  A marker committed at sequence ``M`` is the
effective scope for every event committed at sequence ``E > M``.  An event at
``E < M`` was matched against the previous scope, never retroactively against
the new one.
"""

from __future__ import annotations

import json
from typing import Any


class ScopeError(ValueError):
    """Raised when a subscription scope is invalid."""


def canonical_scope_json(scope: dict[str, Any]) -> str:
    return json.dumps(scope, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def normalize_scope(value: Any) -> dict[str, list[str]]:
    """Normalize user input into ``{"channels": [...], "prefixes": [...]}``."""
    if value is None:
        value = {}
    if isinstance(value, str):
        value = {"channels": [value]}
    elif isinstance(value, list):
        value = {"channels": value}
    if not isinstance(value, dict):
        raise ScopeError("scope must be an object, a channel string, or a list")

    raw_channels = value.get("channels", [])
    raw_prefixes = value.get("prefixes", [])
    if raw_channels is None:
        raw_channels = []
    if raw_prefixes is None:
        raw_prefixes = []
    if not isinstance(raw_channels, list) or not isinstance(raw_prefixes, list):
        raise ScopeError("scope.channels and scope.prefixes must be lists")

    channels: set[str] = set()
    prefixes: set[str] = set()
    for item in raw_channels:
        if not isinstance(item, str) or not item.strip():
            raise ScopeError("scope.channels entries must be non-empty strings")
        channels.add(item.strip())
    for item in raw_prefixes:
        if not isinstance(item, str) or not item:
            raise ScopeError("scope.prefixes entries must be non-empty strings")
        prefixes.add(item)

    return {
        "channels": sorted(channels),
        "prefixes": sorted(prefixes),
    }


def scope_matches(scope: dict[str, Any], channel: str) -> bool:
    channels = scope.get("channels", [])
    prefixes = scope.get("prefixes", [])
    if "*" in channels or channel in channels:
        return True
    return any(channel.startswith(prefix) for prefix in prefixes)


def parse_scope_json(text: str) -> dict[str, list[str]]:
    return normalize_scope(json.loads(text))
