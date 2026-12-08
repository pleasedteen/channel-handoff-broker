"""SQLite persistence layer for the local message broker."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any

from .accounting import WriteMeter

# Bumped when the persistent delivery identity / cursor contract changes.
# Version 1 is the original positional ``dlv:<sub>:<position>`` scheme; version
# 2 uses stable per-item delivery ids (``...:marker:<marker_id>`` /
# ``...:event:<seq>``) while keeping ``ack_position`` as the ordinal cursor and
# preserving every ``ack_log`` row written by older releases.
SCHEMA_VERSION = 2

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('commit_seq', 0);
INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', 1);

CREATE TABLE IF NOT EXISTS commit_log (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    detail_json TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    current_scope_json TEXT NOT NULL,
    current_revision INTEGER NOT NULL DEFAULT 1,
    created_seq INTEGER NOT NULL,
    ack_position INTEGER NOT NULL DEFAULT 0,
    acked_delivery_id TEXT,
    acked_item_ref TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scope_markers (
    id TEXT PRIMARY KEY,
    subscription_id TEXT NOT NULL
        REFERENCES subscriptions(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    seq INTEGER NOT NULL UNIQUE,
    reason TEXT NOT NULL,
    scope_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(subscription_id, revision)
);
CREATE INDEX IF NOT EXISTS idx_scope_markers_sub_seq
    ON scope_markers(subscription_id, seq);

CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    channel TEXT NOT NULL,
    event_type TEXT NOT NULL,
    headers_json TEXT NOT NULL,
    body_encoding TEXT NOT NULL,
    body BLOB,
    body_size INTEGER NOT NULL,
    body_deleted INTEGER NOT NULL DEFAULT 0,
    body_reclaimed_at TEXT,
    source TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_channel_seq ON events(channel, seq);
CREATE INDEX IF NOT EXISTS idx_events_body_reclaim ON events(body_deleted, seq);

CREATE TABLE IF NOT EXISTS ack_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    subscription_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    delivery_id TEXT NOT NULL,
    item_type TEXT NOT NULL,
    item_ref TEXT NOT NULL,
    item_seq INTEGER,
    acked_at TEXT NOT NULL,
    UNIQUE(subscription_id, position)
);
CREATE INDEX IF NOT EXISTS idx_ack_log_sub ON ack_log(subscription_id, position);
CREATE INDEX IF NOT EXISTS idx_ack_log_sub_delivery
    ON ack_log(subscription_id, delivery_id);
"""


class StorageError(RuntimeError):
    pass


class Store:
    """Owns one serialized write connection and short read connections."""

    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        # Every commit/scope/ack/cleanup mutation takes this lock and uses the
        # same write connection.  SQLite still provides the durability and
        # crash recovery; the lock makes commit-sequence assignment strictly
        # correspond to API commit order in this process.
        self.write_lock = threading.RLock()
        self._write = sqlite3.connect(
            self.path, timeout=30.0, check_same_thread=False, isolation_level=None
        )
        self._write.row_factory = sqlite3.Row
        self._write.execute("PRAGMA busy_timeout=30000")
        self._write.executescript(SCHEMA)
        # The schema script leaves journal mode in WAL for file databases.
        # Ensure the write connection has the same foreign-key setting.
        self._write.execute("PRAGMA foreign_keys=ON")
        self._migrate()
        self._closed = False

    def _meta_int(self, key: str, default: int = 0) -> int:
        row = self._write.execute(
            "SELECT value FROM meta WHERE key = ?", (key,)
        ).fetchone()
        return int(row["value"]) if row is not None else default

    def _migrate(self) -> None:
        """Upgrade an older database in place without losing ack progress.

        The delivery cursor is the integer ``subscriptions.ack_position`` and
        the per-position audit trail lives in ``ack_log``; both are untouched
        by upgrades.  Older clients may still send legacy positional delivery
        ids; those remain readable in ``ack_log`` for duplicate detection but
        are never reinterpreted as the current stable item.
        """
        version = self._meta_int("schema_version", 1)
        if version < 2:
            # v1 -> v2: stable item identity for delivery ids and the
            # delivery-id duplicate lookup index (created by SCHEMA above).
            # No cursor or ack_log rewrite is needed: ack_position already
            # stores how many stream positions were confirmed.
            self._write.execute(
                "INSERT INTO meta(key, value) VALUES ('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (SCHEMA_VERSION,),
            )
            self._write.commit()
        elif version > SCHEMA_VERSION:
            # Opening a database written by a newer release is allowed; the
            # broker only relies on the stable table shape below.
            pass

    def schema_version(self) -> int:
        return self._meta_int("schema_version", 1)

    def read_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def close(self) -> None:
        with self.write_lock:
            if getattr(self, "_closed", False):
                return
            self._closed = True
            self._write.close()

    @property
    def write_conn(self) -> sqlite3.Connection:
        return self._write

    @staticmethod
    def count(meter: WriteMeter | None, field_name: str, value: Any) -> None:
        if meter is not None:
            meter.add(field_name, value)

    def next_commit_seq(
        self, conn: sqlite3.Connection, meter: WriteMeter | None = None
    ) -> int:
        row = conn.execute(
            "SELECT value FROM meta WHERE key = 'commit_seq'"
        ).fetchone()
        if row is None:  # pragma: no cover - schema always initializes it
            raise StorageError("commit_seq meta row is missing")
        seq = int(row["value"]) + 1
        self.count(meter, "meta.value(commit_seq)", seq)
        conn.execute(
            "UPDATE meta SET value = ? WHERE key = 'commit_seq'", (seq,)
        )
        return seq

    def insert_commit_log(
        self,
        conn: sqlite3.Connection,
        *,
        seq: int,
        kind: str,
        ref: str,
        created_at: str,
        detail_json: str | None = None,
        meter: WriteMeter | None = None,
    ) -> None:
        self.count(meter, "commit_log.seq", seq)
        self.count(meter, "commit_log.kind", kind)
        self.count(meter, "commit_log.ref", ref)
        self.count(meter, "commit_log.detail_json", detail_json)
        self.count(meter, "commit_log.created_at", created_at)
        conn.execute(
            """
            INSERT INTO commit_log(seq, kind, ref, detail_json, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (seq, kind, ref, detail_json, created_at),
        )

    def insert_subscription(
        self,
        conn: sqlite3.Connection,
        *,
        sub_id: str,
        name: str,
        scope_json: str,
        revision: int,
        created_seq: int,
        created_at: str,
        meter: WriteMeter | None = None,
    ) -> None:
        values = {
            "subscriptions.id": sub_id,
            "subscriptions.name": name,
            "subscriptions.current_scope_json": scope_json,
            "subscriptions.current_revision": revision,
            "subscriptions.created_seq": created_seq,
            "subscriptions.ack_position": 0,
            "subscriptions.acked_delivery_id": None,
            "subscriptions.acked_item_ref": None,
            "subscriptions.status": "active",
            "subscriptions.created_at": created_at,
            "subscriptions.updated_at": created_at,
        }
        if meter is not None:
            meter.add_mapping(values)
        conn.execute(
            """
            INSERT INTO subscriptions(
                id, name, current_scope_json, current_revision, created_seq,
                ack_position, acked_delivery_id, acked_item_ref, status,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(values.values()),
        )

    def insert_scope_marker(
        self,
        conn: sqlite3.Connection,
        *,
        marker_id: str,
        sub_id: str,
        revision: int,
        seq: int,
        reason: str,
        scope_json: str,
        created_at: str,
        meter: WriteMeter | None = None,
    ) -> None:
        values = {
            "scope_markers.id": marker_id,
            "scope_markers.subscription_id": sub_id,
            "scope_markers.revision": revision,
            "scope_markers.seq": seq,
            "scope_markers.reason": reason,
            "scope_markers.scope_json": scope_json,
            "scope_markers.created_at": created_at,
        }
        if meter is not None:
            meter.add_mapping(values)
        conn.execute(
            """
            INSERT INTO scope_markers(
                id, subscription_id, revision, seq, reason, scope_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(values.values()),
        )

    def update_subscription_scope(
        self,
        conn: sqlite3.Connection,
        *,
        sub_id: str,
        scope_json: str,
        revision: int,
        updated_at: str,
        meter: WriteMeter | None = None,
    ) -> None:
        self.count(meter, "subscriptions.current_scope_json", scope_json)
        self.count(meter, "subscriptions.current_revision", revision)
        self.count(meter, "subscriptions.updated_at", updated_at)
        conn.execute(
            """
            UPDATE subscriptions
               SET current_scope_json = ?,
                   current_revision = ?,
                   updated_at = ?
             WHERE id = ?
            """,
            (scope_json, revision, updated_at, sub_id),
        )

    def insert_event(
        self,
        conn: sqlite3.Connection,
        *,
        seq: int,
        event_id: str,
        channel: str,
        event_type: str,
        headers_json: str,
        body_encoding: str,
        body: bytes,
        body_size: int,
        source: str,
        created_at: str,
        meter: WriteMeter | None = None,
    ) -> None:
        values = {
            "events.seq": seq,
            "events.event_id": event_id,
            "events.channel": channel,
            "events.event_type": event_type,
            "events.headers_json": headers_json,
            "events.body_encoding": body_encoding,
            "events.body": body,
            "events.body_size": body_size,
            "events.body_deleted": 0,
            "events.body_reclaimed_at": None,
            "events.source": source,
            "events.created_at": created_at,
        }
        if meter is not None:
            meter.add_mapping(values)
        conn.execute(
            """
            INSERT INTO events(
                seq, event_id, channel, event_type, headers_json,
                body_encoding, body, body_size, body_deleted,
                body_reclaimed_at, source, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(values.values()),
        )

    def update_ack_cursor(
        self,
        conn: sqlite3.Connection,
        *,
        sub_id: str,
        old_position: int,
        new_position: int,
        delivery_id: str,
        item_ref: str,
        acked_at: str,
    ) -> int:
        cur = conn.execute(
            """
            UPDATE subscriptions
               SET ack_position = ?,
                   acked_delivery_id = ?,
                   acked_item_ref = ?,
                   updated_at = ?
             WHERE id = ? AND ack_position = ?
            """,
            (new_position, delivery_id, item_ref, acked_at, sub_id, old_position),
        )
        return cur.rowcount

    def insert_ack_log(
        self,
        conn: sqlite3.Connection,
        *,
        sub_id: str,
        position: int,
        delivery_id: str,
        item_type: str,
        item_ref: str,
        item_seq: int | None,
        acked_at: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO ack_log(
                subscription_id, position, delivery_id, item_type,
                item_ref, item_seq, acked_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                sub_id,
                position,
                delivery_id,
                item_type,
                item_ref,
                item_seq,
                acked_at,
            ),
        )

    def reclaim_event_bodies(
        self,
        conn: sqlite3.Connection,
        *,
        seq_list: list[int],
        reclaimed_at: str,
    ) -> int:
        if not seq_list:
            return 0
        placeholders = ",".join("?" for _ in seq_list)
        cur = conn.execute(
            f"""
            UPDATE events
               SET body = NULL,
                   body_deleted = 1,
                   body_reclaimed_at = ?
             WHERE seq IN ({placeholders})
               AND body_deleted = 0
            """,
            (reclaimed_at, *seq_list),
        )
        return cur.rowcount
