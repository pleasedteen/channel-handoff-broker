"""SQLite persistence layer for the local message broker."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any

from .accounting import WriteMeter

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('commit_seq', 0);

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

-- Round-based body cleanup.  A round fixes its target set at creation time:
-- only events that were already reclaimable (needed by nobody) and still had
-- their body stored at that instant, with seq <= target_high_water_seq, belong
-- to the round.  Progress is a single seq cursor plus cumulative counters, so
-- round-state writes never scale with the number of candidate bodies.
CREATE TABLE IF NOT EXISTS cleanup_rounds (
    id TEXT PRIMARY KEY,
    target_high_water_seq INTEGER NOT NULL,
    cursor_seq INTEGER NOT NULL DEFAULT 0,
    deleted_count INTEGER NOT NULL DEFAULT 0,
    deleted_bytes INTEGER NOT NULL DEFAULT 0,
    batches_run INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_cleanup_rounds_status
    ON cleanup_rounds(status, cursor_seq);

-- Ack-position snapshot of every subscription existing at round creation.
-- Its size scales with the subscription count, never with the candidate body
-- count, keeping the round-start write bound independent of the target size.
CREATE TABLE IF NOT EXISTS cleanup_round_subs (
    round_id TEXT NOT NULL
        REFERENCES cleanup_rounds(id) ON DELETE CASCADE,
    subscription_id TEXT NOT NULL,
    ack_position INTEGER NOT NULL,
    created_seq INTEGER NOT NULL,
    PRIMARY KEY (round_id, subscription_id)
);
CREATE INDEX IF NOT EXISTS idx_cleanup_round_subs
    ON cleanup_round_subs(round_id, subscription_id);

-- The round's frozen target set, stored as compact seq-only rows (plus the
-- body_size captured at round start).  Each row is a fixed-width integer pair,
-- so round-start write volume grows by a constant per candidate regardless of
-- body size: the bound stays independent of the candidate *body* count/size.
-- Persisting the set makes it survive deletions and restarts unchanged.
CREATE TABLE IF NOT EXISTS cleanup_round_targets (
    round_id TEXT NOT NULL
        REFERENCES cleanup_rounds(id) ON DELETE CASCADE,
    event_seq INTEGER NOT NULL,
    body_size INTEGER NOT NULL,
    PRIMARY KEY (round_id, event_seq)
);
CREATE INDEX IF NOT EXISTS idx_cleanup_round_targets
    ON cleanup_round_targets(round_id, event_seq);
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
        self._closed = False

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

    # --------------------------------------------------------- cleanup rounds

    def insert_cleanup_round(
        self,
        conn: sqlite3.Connection,
        *,
        round_id: str,
        high_water_seq: int,
        created_at: str,
        meter: WriteMeter | None = None,
    ) -> None:
        # Note: target_count/target_bytes are deliberately not stored; they are
        # derived deterministically from the high-water seq and the round-start
        # ack snapshots.  Keeping candidate-derived numbers out of the written
        # row makes round-start write bytes independent of the candidate count.
        values = {
            "cleanup_rounds.id": round_id,
            "cleanup_rounds.target_high_water_seq": high_water_seq,
            "cleanup_rounds.cursor_seq": 0,
            "cleanup_rounds.deleted_count": 0,
            "cleanup_rounds.deleted_bytes": 0,
            "cleanup_rounds.batches_run": 0,
            "cleanup_rounds.status": "active",
            "cleanup_rounds.created_at": created_at,
            "cleanup_rounds.updated_at": created_at,
            "cleanup_rounds.completed_at": None,
        }
        if meter is not None:
            meter.add_mapping(values)
        conn.execute(
            """
            INSERT INTO cleanup_rounds(
                id, target_high_water_seq, cursor_seq, deleted_count, deleted_bytes,
                batches_run, status, created_at, updated_at, completed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(values.values()),
        )

    def insert_cleanup_round_snapshot(
        self,
        conn: sqlite3.Connection,
        *,
        round_id: str,
        subscription_id: str,
        ack_position: int,
        created_seq: int,
    ) -> None:
        # Snapshot rows are part of round-start bookkeeping.  Their number is
        # bounded by the subscription count, independent of candidate bodies.
        conn.execute(
            """
            INSERT INTO cleanup_round_subs(
                round_id, subscription_id, ack_position, created_seq
            ) VALUES (?, ?, ?, ?)
            """,
            (round_id, subscription_id, ack_position, created_seq),
        )

    def get_cleanup_round(
        self, conn: sqlite3.Connection, round_id: str
    ) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM cleanup_rounds WHERE id = ?", (round_id,)
        ).fetchone()

    def list_cleanup_rounds(self, conn: sqlite3.Connection) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM cleanup_rounds ORDER BY created_at ASC, id ASC"
        ).fetchall()

    def get_round_snapshots(
        self, conn: sqlite3.Connection, round_id: str
    ) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM cleanup_round_subs WHERE round_id = ? "
            "ORDER BY subscription_id ASC",
            (round_id,),
        ).fetchall()

    def insert_cleanup_round_targets(
        self,
        conn: sqlite3.Connection,
        *,
        round_id: str,
        targets: list[tuple[int, int]],
    ) -> None:
        if not targets:
            return
        conn.executemany(
            "INSERT INTO cleanup_round_targets(round_id, event_seq, body_size) "
            "VALUES (?, ?, ?)",
            [(round_id, seq, size) for seq, size in targets],
        )

    def get_round_targets(
        self, conn: sqlite3.Connection, round_id: str
    ) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT event_seq AS seq, body_size FROM cleanup_round_targets "
            "WHERE round_id = ? ORDER BY event_seq ASC",
            (round_id,),
        ).fetchall()

    def update_cleanup_round_progress(
        self,
        conn: sqlite3.Connection,
        *,
        round_id: str,
        cursor_seq: int,
        added_deleted_count: int,
        added_deleted_bytes: int,
        updated_at: str,
        completed_at: str | None,
        status: str,
    ) -> None:
        conn.execute(
            """
            UPDATE cleanup_rounds
               SET cursor_seq = ?,
                   deleted_count = deleted_count + ?,
                   deleted_bytes = deleted_bytes + ?,
                   batches_run = batches_run + 1,
                   status = ?,
                   updated_at = ?,
                   completed_at = ?
             WHERE id = ?
            """,
            (
                cursor_seq,
                added_deleted_count,
                added_deleted_bytes,
                status,
                updated_at,
                completed_at,
                round_id,
            ),
        )
