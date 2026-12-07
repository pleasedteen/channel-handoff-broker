"""Logical persisted-field byte accounting.

The broker uses SQLite, but the requirement asks for a deterministic upper
bound on the *logical* bytes carried by newly added or rewritten persisted
field values.  ``WriteMeter`` counts each bound field value using the same
payload-size rules as SQLite record serial types:

* TEXT values are counted as UTF-8 bytes;
* BLOB values are counted as their raw byte length;
* INTEGER values are counted as the number of content bytes SQLite needs for
  their signed integer range (serial types 1..6, while 0 and 1 are encoded in
  the serial type itself and therefore have zero value payload bytes);
* NULL has no value payload.

The meter deliberately does not count SQL text, indexes, SQLite page
headers, WAL frames, or unrelated request/response network bytes.  It is the
field-value write accounting required by the project.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


def sqlite_integer_field_bytes(value: int) -> int:
    """Return SQLite's integer record content length for ``value``."""
    if isinstance(value, bool):
        value = int(value)
    if value == 0 or value == 1:
        # SQLite serial types 8 and 9 encode the integer in the type code.
        return 0
    if -128 <= value <= 127:
        return 1
    if -32_768 <= value <= 32_767:
        return 2
    if -8_388_608 <= value <= 8_388_607:
        return 3
    if -2_147_483_648 <= value <= 2_147_483_647:
        return 4
    if -140_737_488_355_328 <= value <= 140_737_488_355_327:
        return 6
    return 8


def encoded_field_bytes(value: Any) -> int:
    """Return the storage-encoding payload length of one persisted field."""
    if value is None:
        return 0
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return len(bytes(value))
    if isinstance(value, bool):
        return sqlite_integer_field_bytes(int(value))
    if isinstance(value, int):
        return sqlite_integer_field_bytes(value)
    if isinstance(value, float):
        return 8
    # All values written by this broker are normally pre-serialized to JSON
    # strings or bytes.  This fallback keeps the meter total defensible.
    import json

    return len(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )


@dataclass
class WriteMeter:
    """Accumulate field-value bytes for one request/transaction."""

    total_bytes: int = 0
    field_count: int = 0
    breakdown: dict[str, int] = field(default_factory=dict)

    def add(self, field_name: str, value: Any) -> int:
        size = encoded_field_bytes(value)
        self.total_bytes += size
        self.field_count += 1
        self.breakdown[field_name] = self.breakdown.get(field_name, 0) + size
        return size

    def add_mapping(self, mapping: dict[str, Any]) -> None:
        for name, value in mapping.items():
            self.add(name, value)

    def as_dict(self) -> dict[str, Any]:
        return {
            "logical_write_bytes": self.total_bytes,
            "persisted_field_count": self.field_count,
            "field_bytes_breakdown": dict(sorted(self.breakdown.items())),
            "accounting": "sqlite-field-value-encoding-v1",
        }
