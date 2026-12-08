#!/usr/bin/env python3
"""End-to-end self-test for the local Python/SQLite message broker.

Run from the project root:

    python3 scripts/self_test.py

The script starts two real HTTP broker subprocesses on ephemeral local ports,
exercises concurrent simulated publishing, strict ack/order semantics, scope
handoff markers, process restart recovery, incremental body cleanup, and the
subscription-independent write-byte bound.  It uses only the Python standard
library.
"""

from __future__ import annotations

import bisect
import concurrent.futures
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import as_completed
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from broker.broker import Broker  # noqa: E402
from broker.client import BrokerClient, BrokerClientError  # noqa: E402
from broker.errors import BrokerError  # noqa: E402
from broker.worker import DutyWorker  # noqa: E402


class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.started = time.monotonic()

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===", flush=True)

    def check(self, condition: bool, label: str, detail: Any = None) -> None:
        if condition:
            self.passed += 1
            print(f"  [PASS] {label}", flush=True)
        else:
            print(f"  [FAIL] {label}", flush=True)
            if detail is not None:
                print(f"         detail: {detail}", flush=True)
            raise AssertionError(label)

    def elapsed(self) -> float:
        return time.monotonic() - self.started


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


class ServerProcess:
    def __init__(self, db_path: Path, port: int):
        self.db_path = db_path
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.proc: subprocess.Popen[bytes] | None = None
        self.log_path = db_path.with_suffix(".server.log")
        self._log_handle = None

    def start(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_handle = self.log_path.open("wb")
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + (
            os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
        )
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "broker.cli",
                "serve",
                "--db",
                str(self.db_path),
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            cwd=str(ROOT),
            env=env,
            stdout=self._log_handle,
            stderr=subprocess.STDOUT,
        )
        client = BrokerClient(self.base_url, timeout=1.0)
        deadline = time.monotonic() + 25.0
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self._log_handle.flush()
                log_text = self.log_path.read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(f"broker exited early; log:\n{log_text}")
            try:
                health = client.health()
                if health.get("status") == "ok":
                    print(
                        f"  [server] ready {self.base_url} db={self.db_path.name} "
                        f"log={self.log_path}",
                        flush=True,
                    )
                    return
            except BrokerClientError as exc:
                last_error = exc
            time.sleep(0.05)
        raise RuntimeError(f"broker did not become ready: {last_error}")

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if self._log_handle is not None:
            self._log_handle.close()
            self._log_handle = None
        self.proc = None

    def restart(self) -> None:
        print(f"  [server] restarting {self.base_url} ...", flush=True)
        self.stop()
        self.start()


def drain_subscription(client: BrokerClient, sub_id: str, max_items: int = 2000) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for _ in range(max_items):
        response = client.next_delivery(sub_id, wait_seconds=0.0)
        delivery = response.get("delivery")
        if delivery is None:
            return items
        ack = client.ack(sub_id, delivery["delivery_id"])
        if not ack.get("acknowledged"):
            raise RuntimeError(f"ack failed for {delivery['delivery_id']}: {ack}")
        items.append(delivery)
    raise RuntimeError(f"subscription {sub_id} exceeded max_items={max_items}")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    records = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line and not line.startswith("#"):
                records.append(json.loads(line))
    return records


# ------------------------------------------------------------ section 6 helpers


class RecordingClient:
    """Delegate to a real BrokerClient while recording claims/acks."""

    def __init__(self, inner: BrokerClient):
        self.inner = inner
        self.ack_calls: list[dict[str, str]] = []
        self.next_calls = 0

    def ensure_subscription(self, name: str, scope: Any = None) -> dict[str, Any]:
        return self.inner.ensure_subscription(name, scope)

    def next_delivery(self, subscription_id: str, wait_seconds: float = 0.0) -> dict[str, Any]:
        self.next_calls += 1
        return self.inner.next_delivery(subscription_id, wait_seconds)

    def ack(self, subscription_id: str, delivery_id: str) -> dict[str, Any]:
        self.ack_calls.append(
            {"subscription_id": subscription_id, "delivery_id": delivery_id}
        )
        return self.inner.ack(subscription_id, delivery_id)


class LossyAckClient(RecordingClient):
    """Model an ack whose server-side commit succeeded but whose reply is lost."""

    def __init__(self, inner: BrokerClient, drop_count: int = 1):
        super().__init__(inner)
        self.drop_remaining = drop_count
        self.lost_delivery_ids: list[str] = []

    def ack(self, subscription_id: str, delivery_id: str) -> dict[str, Any]:
        self.ack_calls.append(
            {"subscription_id": subscription_id, "delivery_id": delivery_id}
        )
        # The server processes and durably commits the ack first ...
        result = self.inner.ack(subscription_id, delivery_id)
        if self.drop_remaining > 0:
            self.drop_remaining -= 1
            self.lost_delivery_ids.append(delivery_id)
            # ... and then the response (or the client's view of it) is lost.
            raise BrokerClientError("simulated ack response lost after durable commit")
        return result


# Schema as written by the original release (positional dlv:<sub>:<n> ids).
LEGACY_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('commit_seq', 4);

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
"""

LEGACY_TS = "2026-12-08T00:00:00.000000Z"
LEGACY_SCOPE_V1 = json.dumps({"channels": ["old"], "prefixes": []}, sort_keys=True)
LEGACY_SCOPE_V2 = json.dumps({"channels": ["new"], "prefixes": []}, sort_keys=True)


def build_legacy_database(path: Path) -> None:
    """Create an old-release database with preserved positional ack progress."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=10)
    try:
        conn.executescript(LEGACY_SCHEMA)
        conn.execute(
            "INSERT INTO subscriptions(id, name, current_scope_json, current_revision, "
            "created_seq, ack_position, acked_delivery_id, acked_item_ref, status, "
            "created_at, updated_at) VALUES (?, ?, ?, 2, 1, 2, ?, ?, 'active', ?, ?)",
            (
                "sub_legacy",
                "legacy-duty",
                LEGACY_SCOPE_V2,
                "dlv:sub_legacy:2",
                "event:2",
                LEGACY_TS,
                LEGACY_TS,
            ),
        )
        conn.executemany(
            "INSERT INTO scope_markers(id, subscription_id, revision, seq, reason, "
            "scope_json, created_at) VALUES (?, 'sub_legacy', ?, ?, ?, ?, ?)",
            [
                ("mkr_legacy_1", 1, 1, "created", LEGACY_SCOPE_V1, LEGACY_TS),
                ("mkr_legacy_2", 2, 3, "scope_changed", LEGACY_SCOPE_V2, LEGACY_TS),
            ],
        )
        conn.executemany(
            "INSERT INTO events(seq, event_id, channel, event_type, headers_json, "
            "body_encoding, body, body_size, body_deleted, source, created_at) "
            "VALUES (?, ?, ?, 'event', '{}', 'text/utf-8', ?, ?, 0, 'legacy', ?)",
            [
                (2, "leg-old-1", "old", b"LEGACY-OLD-BODY", len(b"LEGACY-OLD-BODY"), LEGACY_TS),
                (4, "leg-new-1", "new", b"LEGACY-NEW-BODY", len(b"LEGACY-NEW-BODY"), LEGACY_TS),
            ],
        )
        conn.executemany(
            "INSERT INTO commit_log(seq, kind, ref, detail_json, created_at) "
            "VALUES (?, ?, ?, NULL, ?)",
            [
                (1, "subscription_created", "sub_legacy", LEGACY_TS),
                (2, "event_published", "leg-old-1", LEGACY_TS),
                (3, "scope_changed", "mkr_legacy_2", LEGACY_TS),
                (4, "event_published", "leg-new-1", LEGACY_TS),
            ],
        )
        # Positional delivery ids from the old scheme; positions 1 and 2 were
        # already confirmed before the upgrade.
        conn.executemany(
            "INSERT INTO ack_log(subscription_id, position, delivery_id, item_type, "
            "item_ref, item_seq, acked_at) VALUES ('sub_legacy', ?, ?, ?, ?, ?, ?)",
            [
                (1, "dlv:sub_legacy:1", "marker", "marker:mkr_legacy_1", 1, LEGACY_TS),
                (2, "dlv:sub_legacy:2", "event", "event:2", 2, LEGACY_TS),
            ],
        )
        conn.commit()
    finally:
        conn.close()


def read_ack_log(db_path: Path, sub_id: str) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db_path), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT position, delivery_id, item_type, item_ref, item_seq "
            "FROM ack_log WHERE subscription_id = ? ORDER BY position ASC",
            (sub_id,),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()


class _InterleaveCursor:
    """Cursor proxy that runs a controlled interleave after marker rows fetch."""

    def __init__(self, cursor: Any, after_fetchall: Any):
        object.__setattr__(self, "_cursor", cursor)
        object.__setattr__(self, "_after", after_fetchall)
        object.__setattr__(self, "_fired", False)

    def fetchall(self) -> list[Any]:
        rows = self._cursor.fetchall()
        if not self._fired:
            self._fired = True
            self._after()
        return rows

    def fetchone(self) -> Any:
        row = self._cursor.fetchone()
        if not self._fired:
            self._fired = True
            self._after()
        return row

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_cursor"), name)


class _InterleaveConn:
    """Connection proxy that injects an interleave around marker queries."""

    def __init__(self, conn: sqlite3.Connection, sub_id: str, after_markers: Any):
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_sub_id", sub_id)
        object.__setattr__(self, "_after_markers", after_markers)

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        cursor = self._conn.execute(sql, *args, **kwargs)
        params = args[0] if args else ()
        values = list(params) if isinstance(params, (tuple, list)) else []
        if (
            isinstance(sql, str)
            and "FROM scope_markers" in sql
            and self._sub_id in [v for v in values if isinstance(v, str)]
        ):
            return _InterleaveCursor(cursor, self._after_markers)
        return cursor

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_conn"), name)

    def close(self) -> None:
        self._conn.close()


def independent_stream_references(db_path: Path, sub_id: str) -> list[dict[str, Any]]:
    """Recompute a subscription's ordered stream directly from raw tables."""
    from broker.scope import parse_scope_json, scope_matches

    conn = sqlite3.connect(str(db_path), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        sub = conn.execute(
            "SELECT created_seq FROM subscriptions WHERE id = ?", (sub_id,)
        ).fetchone()
        markers = conn.execute(
            "SELECT * FROM scope_markers WHERE subscription_id = ? ORDER BY seq ASC",
            (sub_id,),
        ).fetchall()
        marker_seqs = [int(m["seq"]) for m in markers]
        items: list[dict[str, Any]] = []
        for marker in markers:
            scope = parse_scope_json(marker["scope_json"])
            items.append(
                {
                    "kind": "marker",
                    "seq": int(marker["seq"]),
                    "item_ref": f"marker:{marker['id']}",
                    "scope_channels": tuple(sorted(scope["channels"])),
                }
            )
        events = conn.execute(
            "SELECT * FROM events WHERE seq > ? ORDER BY seq ASC",
            (int(sub["created_seq"]),),
        ).fetchall()
        for event in events:
            index = bisect.bisect_left(marker_seqs, int(event["seq"])) - 1
            if index < 0:
                continue
            scope = parse_scope_json(markers[index]["scope_json"])
            if not scope_matches(scope, event["channel"]):
                continue
            items.append(
                {
                    "kind": "event",
                    "seq": int(event["seq"]),
                    "item_ref": f"event:{int(event['seq'])}",
                    "scope_channels": tuple(sorted(scope["channels"])),
                }
            )
        items.sort(key=lambda item: item["seq"])
        return items
    finally:
        conn.close()


def run_handoff_interleaving(report: Report, runtime_dir: Path) -> None:
    """Section 6: deterministic interleaving for handoff/ack-loss succession."""
    report.section("6. 可控交错：并发换范围/领取、确认丢包接班与旧库升级")

    # ------------------------------------------------------- 6.1 stable ids
    stable_db = runtime_dir / "handoff-stable.db"
    stable_broker = Broker(str(stable_db))
    try:
        sub = stable_broker.create_subscription(
            name="handoff-stable", scope={"channels": ["old"]}
        )
        sid = sub["subscription_id"]
        m0_id, m0_seq = sub["marker_id"], int(sub["commit_seq"])
        scope_v1 = sub["scope"]
        e1 = stable_broker.publish_event("old", "H-OLD-1", event_id="h-stable-e1")
        chg1 = stable_broker.change_scope(sid, {"channels": ["old", "new"]})
        e2 = stable_broker.publish_event("new", "H-NEW-1", event_id="h-stable-e2")
        e3 = stable_broker.publish_event("old", "H-OLD-2", event_id="h-stable-e3")
        chg2 = stable_broker.change_scope(sid, {"channels": ["only"]})
        e4 = stable_broker.publish_event("only", "H-ONLY-1", event_id="h-stable-e4")

        expected: list[tuple[Any, ...]] = [
            ("marker", m0_id, m0_seq, scope_v1, f"dlv:{sid}:marker:{m0_id}", m0_id),
            ("event", "h-stable-e1", int(e1["commit_seq"]),
             {"channels": ["old"], "prefixes": []},
             f"dlv:{sid}:event:{e1['commit_seq']}", m0_id),
            ("marker", chg1["marker_id"], int(chg1["commit_seq"]), chg1["scope"],
             f"dlv:{sid}:marker:{chg1['marker_id']}", chg1["marker_id"]),
            ("event", "h-stable-e2", int(e2["commit_seq"]), chg1["scope"],
             f"dlv:{sid}:event:{e2['commit_seq']}", chg1["marker_id"]),
            ("event", "h-stable-e3", int(e3["commit_seq"]), chg1["scope"],
             f"dlv:{sid}:event:{e3['commit_seq']}", chg1["marker_id"]),
            ("marker", chg2["marker_id"], int(chg2["commit_seq"]), chg2["scope"],
             f"dlv:{sid}:marker:{chg2['marker_id']}", chg2["marker_id"]),
            ("event", "h-stable-e4", int(e4["commit_seq"]), chg2["scope"],
             f"dlv:{sid}:event:{e4['commit_seq']}", chg2["marker_id"]),
        ]
        for index, (kind, ref, seq, scope, expected_id, matched_marker) in enumerate(
            expected, start=1
        ):
            response = stable_broker.next_delivery(sid)
            delivery = response["delivery"]
            report.check(delivery is not None, f"6.1 item {index} ({ref}) was claimed")
            if delivery is None:
                break
            report.check(
                delivery["position"] == index,
                f"6.1 {ref}: ordinal position is {index}",
                delivery.get("position"),
            )
            report.check(
                delivery["kind"] == kind and int(delivery["seq"]) == seq,
                f"6.1 {ref}: claimed kind/seq match the committed item",
                {k: delivery.get(k) for k in ("kind", "seq", "item_ref")},
            )
            report.check(
                delivery["delivery_id"] == expected_id,
                f"6.1 {ref}: delivery id is the stable item identity",
                {"got": delivery["delivery_id"], "expected": expected_id},
            )
            report.check(
                not re.fullmatch(rf"dlv:{re.escape(sid)}:\d+", delivery["delivery_id"]),
                f"6.1 {ref}: delivery id is not a reused positional number",
                delivery["delivery_id"],
            )
            report.check(
                delivery.get("scope") == scope,
                f"6.1 {ref}: delivery carries the historical scope in effect at commit",
                {"got": delivery.get("scope"), "expected": scope},
            )
            if kind == "event":
                report.check(
                    delivery.get("matched_marker_id") == matched_marker,
                    f"6.1 {ref}: matched the exact scope marker {matched_marker}",
                    delivery.get("matched_marker_id"),
                )
            ack = stable_broker.acknowledge(sid, delivery["delivery_id"])
            report.check(
                ack["acknowledged"] and not ack["duplicate"]
                and int(ack["ack_position"]) == index,
                f"6.1 ack of {delivery['delivery_id']} advances cursor exactly to {index}",
                ack,
            )
            report.check(
                ack["item"]["item_ref"] == delivery["item_ref"],
                f"6.1 ack confirms the exact claimed object {delivery['item_ref']}",
                ack["item"],
            )
        drained_empty = stable_broker.next_delivery(sid)
        report.check(
            drained_empty["delivery"] is None
            and int(drained_empty["ack_position"]) == len(expected)
            and int(drained_empty["stream_length"]) == len(expected),
            "6.1 stable stream is fully and consecutively acknowledged",
            drained_empty,
        )
        duplicate = stable_broker.acknowledge(sid, expected[0][4])
        report.check(
            duplicate.get("duplicate") is True
            and int(duplicate["ack_position"]) == len(expected),
            "6.1 re-acknowledging a confirmed stable id is duplicate and never moves cursor",
            duplicate,
        )
    finally:
        stable_broker.close()

    # ------------------------------------------------------- 6.2 legacy upgrade
    legacy_path = runtime_dir / "legacy-upgrade.db"
    build_legacy_database(legacy_path)
    legacy_broker = Broker(str(legacy_path))
    try:
        report.check(
            legacy_broker.store.schema_version() >= 2,
            "6.2 old database is opened and stamped with the upgraded schema version",
            legacy_broker.store.schema_version(),
        )
        legacy_sub = legacy_broker.get_subscription("sub_legacy")
        report.check(
            int(legacy_sub["ack_position"]) == 2
            and legacy_sub["acked_delivery_id"] == "dlv:sub_legacy:2",
            "6.2 upgrade preserves the old confirmation progress (cursor=2)",
            legacy_sub,
        )
        for old_id in ("dlv:sub_legacy:1", "dlv:sub_legacy:2"):
            replay = legacy_broker.acknowledge("sub_legacy", old_id)
            report.check(
                replay.get("duplicate") is True
                and int(replay["ack_position"]) == 2,
                f"6.2 confirmed legacy id {old_id} re-sent counts only as duplicate",
                replay,
            )
        stale_old_id = "dlv:sub_legacy:3"
        try:
            legacy_broker.acknowledge("sub_legacy", stale_old_id)
            report.check(False, "6.2 unconfirmed legacy positional id is rejected")
        except BrokerError as exc:
            report.check(
                exc.status == 409 and exc.code == "ack_not_current"
                and exc.details.get("legacy_positional_id") is True
                and exc.details.get("current_delivery_id")
                == "dlv:sub_legacy:marker:mkr_legacy_2",
                "6.2 an unconfirmed old positional id does not advance the cursor; "
                "the current stable marker id is reported",
                exc.to_payload(),
            )
        report.check(
            int(legacy_broker.get_subscription("sub_legacy")["ack_position"]) == 2,
            "6.2 cursor still at 2 after the stale legacy ack",
        )
        reclaimed_marker = legacy_broker.next_delivery("sub_legacy")["delivery"]
        report.check(
            reclaimed_marker["kind"] == "marker"
            and reclaimed_marker["position"] == 3
            and reclaimed_marker["delivery_id"]
            == "dlv:sub_legacy:marker:mkr_legacy_2"
            and reclaimed_marker["scope"] == {"channels": ["new"], "prefixes": []},
            "6.2 re-claim returns the current handoff marker with its stable id/rules",
            reclaimed_marker,
        )
        ack_marker = legacy_broker.acknowledge(
            "sub_legacy", reclaimed_marker["delivery_id"]
        )
        report.check(
            int(ack_marker["ack_position"]) == 3
            and ack_marker["item"]["item_ref"] == "marker:mkr_legacy_2",
            "6.2 the re-claimed marker can be confirmed normally",
            ack_marker,
        )
        reclaimed_event = legacy_broker.next_delivery("sub_legacy")["delivery"]
        report.check(
            reclaimed_event["event_id"] == "leg-new-1"
            and reclaimed_event["delivery_id"] == "dlv:sub_legacy:event:4"
            and reclaimed_event["scope"] == {"channels": ["new"], "prefixes": []},
            "6.2 the unconfirmed old event is re-claimed with historical scope",
            reclaimed_event,
        )
        ack_event = legacy_broker.acknowledge(
            "sub_legacy", reclaimed_event["delivery_id"]
        )
        report.check(int(ack_event["ack_position"]) == 4,
                     "6.2 re-claimed old event confirms and reaches stream end", ack_event)
        legacy_empty = legacy_broker.next_delivery("sub_legacy")
        report.check(legacy_empty["delivery"] is None
                     and int(legacy_empty["ack_position"]) == 4,
                     "6.2 upgraded subscription is fully drained", legacy_empty)
        legacy_rows = read_ack_log(legacy_path, "sub_legacy")
        report.check(
            [row["delivery_id"] for row in legacy_rows]
            == [
                "dlv:sub_legacy:1",
                "dlv:sub_legacy:2",
                "dlv:sub_legacy:marker:mkr_legacy_2",
                "dlv:sub_legacy:event:4",
            ],
            "6.2 ack log keeps legacy rows and appends stable-id confirmations in order",
            legacy_rows,
        )
    finally:
        legacy_broker.close()

    # --------------------------------------------- 6.2b torn-snapshot interleave
    torn_db = runtime_dir / "handoff-torn.db"
    torn_broker = Broker(str(torn_db))
    try:
        torn_sub = torn_broker.create_subscription(
            name="handoff-torn", scope={"channels": ["old"]}
        )
        torn_sid = torn_sub["subscription_id"]
        torn_m0_id = torn_sub["marker_id"]
        marker_fetch = {"count": 0, "fired": False, "m1_id": None}
        original_read_conn = torn_broker.store.read_conn

        def torn_interleave() -> None:
            marker_fetch["count"] += 1
            if marker_fetch["count"] != 2 or marker_fetch["fired"]:
                return
            marker_fetch["fired"] = True

            def commit_handoff() -> None:
                # Committed between the marker rows fetch and the events query
                # of the in-flight claim rebuild: a new scope marker at seq 2
                # and an old-channel event at seq 3 (matched by the new scope
                # rule, so a consistent rebuild filters it out).
                changed = torn_broker.change_scope(torn_sid, {"channels": ["new"]})
                marker_fetch["m1_id"] = changed["marker_id"]
                torn_broker.publish_event(
                    "old", "TORN-LATE-EVENT", event_id="torn-late-1"
                )

            thread = threading.Thread(target=commit_handoff, daemon=True)
            thread.start()
            thread.join(timeout=5)

        torn_broker.store.read_conn = lambda: _InterleaveConn(  # type: ignore[method-assign]
            original_read_conn(), torn_sid, torn_interleave
        )

        m0_delivery = torn_broker.next_delivery(torn_sid)["delivery"]
        torn_broker.acknowledge(torn_sid, m0_delivery["delivery_id"])

        gated = torn_broker.next_delivery(torn_sid)
        gated_delivery = gated["delivery"]
        report.check(
            gated_delivery is None and int(gated["stream_length"]) == 1
            and int(gated["ack_position"]) == 1,
            "6.2b interleaved rebuild stays on one consistent snapshot "
            "(old state after M0 only) instead of mixing marker/event views",
            gated,
        )
        following = torn_broker.next_delivery(torn_sid)["delivery"]
        # The consistent new state's current item is the scope-change marker
        # (the late old event does not match the new scope).  Ack the id that
        # was actually returned and require the ack object to be that marker.
        report.check(
            following["kind"] == "marker"
            and following["item_ref"] == f"marker:{marker_fetch['m1_id']}"
            and following["delivery_id"]
            == f"dlv:{torn_sid}:marker:{marker_fetch['m1_id']}"
            and following["scope"] == {"channels": ["new"], "prefixes": []},
            "6.2b after the interleave the scope-change marker is the current item "
            "with its stable identity and new rules",
            following,
        )
        torn_ack = torn_broker.acknowledge(torn_sid, following["delivery_id"])
        report.check(
            torn_ack["item"]["item_ref"] == following["item_ref"]
            and torn_ack["item"]["kind"] == "marker",
            "6.2b ack advances exactly the claimed marker; an event and marker "
            "never share an ackable identity",
            torn_ack,
        )
        torn_empty = torn_broker.next_delivery(torn_sid)
        report.check(
            torn_empty["delivery"] is None and int(torn_empty["ack_position"]) == 2,
            "6.2b torn interleaving leaves a consistent drained cursor",
            torn_empty,
        )
        torn_rows = read_ack_log(torn_db, torn_sid)
        report.check(
            [row["item_ref"] for row in torn_rows]
            == [f"marker:{torn_m0_id}", f"marker:{marker_fetch['m1_id']}"]
            and all(
                row["delivery_id"] == f"dlv:{torn_sid}:{row['item_ref']}"
                for row in torn_rows
            ),
            "6.2b ack log recorded exactly the two markers with stable delivery ids "
            "(the torn event was never confirmed under a marker's position)",
            torn_rows,
        )
    finally:
        torn_broker.close()

    # ------------------------------------------------------- 6.5 concurrent stress
    stress_db = runtime_dir / "handoff-concurrent.db"
    stress_broker = Broker(str(stress_db))
    try:
        stress_sub = stress_broker.create_subscription(
            name="conc-duty", scope={"channels": ["c0"]}
        )
        stress_sid = stress_sub["subscription_id"]
        stop_event = threading.Event()
        handled: list[dict[str, Any]] = []
        stress_errors: list[str] = []
        barrier = threading.Barrier(4)
        stress_scopes = [
            {"channels": ["c0"], "prefixes": []},
            {"channels": ["c0", "c1"], "prefixes": []},
            {"channels": ["c1"], "prefixes": []},
            {"channels": ["c0", "c1", "c2"], "prefixes": []},
        ]

        def claimer(worker_id: int) -> None:
            try:
                barrier.wait(timeout=5)
                guard = 0
                while not stop_event.is_set() and guard < 5000:
                    guard += 1
                    response = stress_broker.next_delivery(stress_sid, wait_seconds=0.0)
                    delivery = response.get("delivery")
                    if delivery is None:
                        time.sleep(0.002)
                        continue
                    scope = delivery.get("scope") or {}
                    handled.append(
                        {
                            "worker": worker_id,
                            "delivery_id": delivery["delivery_id"],
                            "item_ref": delivery["item_ref"],
                            "kind": delivery["kind"],
                            "scope_channels": tuple(sorted(scope.get("channels", []))),
                        }
                    )
                    ack = stress_broker.acknowledge(stress_sid, delivery["delivery_id"])
                    if not ack.get("acknowledged"):
                        stress_errors.append(
                            f"claimer {worker_id} ack not acknowledged: {ack}"
                        )
            except Exception as exc:  # noqa: BLE001
                stress_errors.append(f"claimer {worker_id}: {type(exc).__name__}: {exc}")

        def scope_changer() -> None:
            try:
                barrier.wait(timeout=5)
                for index in range(12):
                    if stop_event.is_set():
                        break
                    stress_broker.change_scope(stress_sid, stress_scopes[index % 4])
                    time.sleep(0.004)
            except Exception as exc:  # noqa: BLE001
                stress_errors.append(f"scope changer: {type(exc).__name__}: {exc}")

        def publisher() -> None:
            try:
                barrier.wait(timeout=5)
                for index in range(48):
                    channel = ("c0", "c1", "c2")[index % 3]
                    stress_broker.publish_event(
                        channel,
                        f"CONCURRENT-BODY-{index}",
                        event_id=f"conc-evt-{index:03d}",
                    )
                    time.sleep(0.0015)
            except Exception as exc:  # noqa: BLE001
                stress_errors.append(f"publisher: {type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=claimer, args=(1,), name="conc-claimer-1"),
            threading.Thread(target=claimer, args=(2,), name="conc-claimer-2"),
            threading.Thread(target=scope_changer, name="conc-scope"),
            threading.Thread(target=publisher, name="conc-publisher"),
        ]
        for thread in threads:
            thread.start()
        # Writers finish on their fixed schedule; then release claimers.
        threads[2].join(timeout=15)
        threads[3].join(timeout=15)
        stop_event.set()
        threads[0].join(timeout=15)
        threads[1].join(timeout=15)
        report.check(
            all(not thread.is_alive() for thread in threads),
            "6.5 all interleaving threads finished within deadlines",
        )
        report.check(not stress_errors, "6.5 concurrent claim/scope/publish produced no protocol errors",
                    stress_errors[:5])

        drained: list[dict[str, Any]] = []
        for _ in range(5000):
            response = stress_broker.next_delivery(stress_sid, wait_seconds=0.0)
            delivery = response.get("delivery")
            if delivery is None:
                final_empty = response
                break
            ack = stress_broker.acknowledge(stress_sid, delivery["delivery_id"])
            if not ack.get("acknowledged"):
                stress_errors.append(f"main drain ack failed: {ack}")
            drained.append(delivery)
        else:
            final_empty = {"delivery": None}
        expected_stream = independent_stream_references(stress_db, stress_sid)
        ack_rows = read_ack_log(stress_db, stress_sid)
        report.check(
            final_empty.get("delivery") is None
            and int(final_empty.get("ack_position", -1)) == len(expected_stream)
            and int(final_empty.get("stream_length", -1)) == len(expected_stream),
            "6.5 after concurrent interleaving the cursor reaches the full reconstructed stream",
            {"final": final_empty, "expected_len": len(expected_stream)},
        )
        report.check(
            [row["item_ref"] for row in ack_rows]
            == [item["item_ref"] for item in expected_stream],
            "6.5 ack_log confirmation order/objects match the independently reconstructed stream",
            {
                "ack_refs": [row["item_ref"] for row in ack_rows],
                "expected_refs": [item["item_ref"] for item in expected_stream],
            },
        )
        report.check(
            all(
                row["delivery_id"] == f"dlv:{stress_sid}:{row['item_ref']}"
                and int(row["position"]) == position
                for position, row in enumerate(ack_rows, start=1)
            ),
            "6.5 every durable confirmation uses the stable delivery id of its exact item",
            ack_rows[:3],
        )
        scope_by_ref = {item["item_ref"]: item["scope_channels"] for item in expected_stream}
        wrong_rules = [
            record for record in handled
            if record["scope_channels"] != scope_by_ref.get(record["item_ref"])
        ]
        report.check(
            not wrong_rules,
            "6.5 every concurrently claimed item was processed under its historical scope",
            wrong_rules[:5],
        )
        report.check(
            len(ack_rows) == len(expected_stream) >= 10
            and any(row["item_type"] == "marker" for row in ack_rows)
            and any(row["item_type"] == "event" for row in ack_rows),
            "6.5 the stress stream contained both handoff markers and events and all were confirmed",
            {"stream_len": len(expected_stream), "ack_rows": len(ack_rows)},
        )
    finally:
        stress_broker.close()

    # --------------------------------------------- 6.3/6.4 real HTTP interleaving
    http_server = ServerProcess(runtime_dir / "handoff-http.db", free_port())
    http_server.start()
    try:
        http_client = BrokerClient(http_server.base_url, timeout=10.0)

        # 6.3 scripted two-client interleaving around a reconnecting duty worker.
        il_sub = http_client.create_subscription(
            name="il-duty", scope={"channels": ["old"]}
        )
        il_sid = il_sub["subscription_id"]
        il_m0 = il_sub["marker_id"]
        il_e1 = http_client.publish(
            "old", "IL-OLD-BODY", event_id="il-old-1", source="selftest-6"
        )
        il_chg = http_client.change_scope(il_sid, {"channels": ["new"]})
        il_m1 = il_chg["marker_id"]
        il_e2 = http_client.publish(
            "new", "IL-NEW-BODY", event_id="il-new-1", source="selftest-6"
        )
        il_e1_seq, il_e2_seq = int(il_e1["commit_seq"]), int(il_e2["commit_seq"])

        recording = RecordingClient(http_client)
        duty = DutyWorker(
            recording,
            name="il-duty",
            scope={"channels": ["old"]},
            poll_wait_seconds=0.01,
            output=lambda _line: None,
        )
        duty.ensure_subscription()
        adopted_scope = duty.local_scope
        report.check(
            adopted_scope == {"channels": ["new"], "prefixes": []},
            "6.3 reconnect GET adopts the subscription's newest scope before claim",
            adopted_scope,
        )

        # Another client advances the cursor between the reconnect GET and the
        # duty program's first claim: it consumes and confirms M0.
        rival = BrokerClient(http_server.base_url, timeout=10.0)
        rival_m0 = rival.next_delivery(il_sid)["delivery"]
        report.check(
            rival_m0["kind"] == "marker"
            and rival_m0["delivery_id"] == f"dlv:{il_sid}:marker:{il_m0}",
            "6.3 rival client claims the creation marker with its stable id",
            rival_m0,
        )
        rival_ack = rival.ack(il_sid, rival_m0["delivery_id"])
        report.check(int(rival_ack["ack_position"]) == 1,
                     "6.3 rival advances the shared cursor to 1", rival_ack)

        # The duty program now claims the old-scope backlog event and drives the
        # real worker handler/ack path.
        report.check(duty.run_once() is True, "6.3 duty claims and processes E_old")
        first_rule = duty.rule_history[-1]
        expected_e1_id = f"dlv:{il_sid}:event:{il_e1_seq}"
        report.check(
            first_rule["kind"] == "event"
            and first_rule["item_ref"] == f"event:{il_e1_seq}"
            and first_rule["delivery_id"] == expected_e1_id
            and first_rule["scope"] == {"channels": ["old"], "prefixes": []}
            and first_rule["scope_source"] == "event_historical_scope",
            "6.3 reconnecting duty applies the CLAIMED EVENT's historical scope "
            "(old), not the adopted current scope (new)",
            first_rule,
        )
        report.check(
            recording.ack_calls[-1]
            == {"subscription_id": il_sid, "delivery_id": expected_e1_id},
            "6.3 the worker acknowledged exactly the claimed event's delivery id",
            recording.ack_calls[-1],
        )
        report.check(duty.local_scope == {"channels": ["old"], "prefixes": []},
                     "6.3 worker rule state was corrected to the event's historical scope")

        report.check(duty.run_once() is True, "6.3 duty claims the scope-change marker")
        marker_rule = duty.rule_history[-1]
        expected_m1_id = f"dlv:{il_sid}:marker:{il_m1}"
        report.check(
            marker_rule["kind"] == "marker"
            and marker_rule["delivery_id"] == expected_m1_id
            and marker_rule["scope"] == {"channels": ["new"], "prefixes": []},
            "6.3 marker switches the worker rules to the new scope in delivery order",
            marker_rule,
        )
        report.check(
            recording.ack_calls[-1]["delivery_id"] == expected_m1_id,
            "6.3 worker acknowledged exactly the handoff marker it processed",
        )

        report.check(duty.run_once() is True, "6.3 duty claims the new-scope event")
        second_event_rule = duty.rule_history[-1]
        expected_e2_id = f"dlv:{il_sid}:event:{il_e2_seq}"
        report.check(
            second_event_rule["delivery_id"] == expected_e2_id
            and second_event_rule["scope"] == {"channels": ["new"], "prefixes": []},
            "6.3 post-marker event uses the new historical scope",
            second_event_rule,
        )
        report.check(
            recording.ack_calls[-1]["delivery_id"] == expected_e2_id,
            "6.3 worker acknowledged exactly the later event it claimed",
        )
        report.check(duty.run_once() is False, "6.3 interleaved subscription is now empty")

        il_rows = read_ack_log(http_server.db_path, il_sid)
        report.check(
            [row["item_ref"] for row in il_rows]
            == [f"marker:{il_m0}", f"event:{il_e1_seq}",
                f"marker:{il_m1}", f"event:{il_e2_seq}"],
            "6.3 durable ack log shows the rival's marker ack followed by the "
            "duty's exact event/marker/event confirmations",
            il_rows,
        )
        report.check(
            [row["delivery_id"] for row in il_rows]
            == [f"dlv:{il_sid}:{row['item_ref']}" for row in il_rows],
            "6.3 all HTTP ack objects match stable delivery identities",
            il_rows,
        )

        # 6.4 durable ack + lost reply -> worker reconnect succession, then the
        # broker process restarts and a fresh worker continues marker order.
        loss_sub = http_client.create_subscription(
            name="loss-duty", scope={"channels": ["lold"]}
        )
        loss_sid = loss_sub["subscription_id"]
        loss_m0 = loss_sub["marker_id"]
        loss_e1 = http_client.publish("lold", "LOSS-OLD-1", event_id="loss-e1")
        loss_chg = http_client.change_scope(loss_sid, {"channels": ["lnew"]})
        loss_m1 = loss_chg["marker_id"]
        loss_e2 = http_client.publish("lnew", "LOSS-NEW-1", event_id="loss-e2")
        loss_e1_seq, loss_e2_seq = int(loss_e1["commit_seq"]), int(loss_e2["commit_seq"])

        lossy_client = LossyAckClient(BrokerClient(http_server.base_url, timeout=10.0))
        loss_worker = DutyWorker(
            lossy_client,
            name="loss-duty",
            scope={"channels": ["lold"]},
            poll_wait_seconds=0.05,
            max_items=3,
            output=lambda _line: None,
        )
        loss_worker.run_forever(reconnect_delay=0.0)
        report.check(
            len(lossy_client.lost_delivery_ids) == 1
            and lossy_client.lost_delivery_ids[0] == f"dlv:{loss_sid}:marker:{loss_m0}",
            "6.4 the first ack (creation marker) was persisted server-side but its "
            "reply was simulated as lost",
            lossy_client.lost_delivery_ids,
        )
        expected_loss_rules = [
            ("marker", f"marker:{loss_m0}", ["lold"]),
            ("event", f"event:{loss_e1_seq}", ["lold"]),
            ("marker", f"marker:{loss_m1}", ["lnew"]),
            ("event", f"event:{loss_e2_seq}", ["lnew"]),
        ]
        actual_loss_rules = [
            (record["kind"], record["item_ref"], record["scope"]["channels"])
            for record in loss_worker.rule_history
        ]
        report.check(
            actual_loss_rules == expected_loss_rules,
            "6.4 after the lost ack the reconnecting worker continued from the first "
            "unconfirmed item and switched rules in marker order",
            actual_loss_rules,
        )
        expected_loss_ack_ids = [
            f"dlv:{loss_sid}:marker:{loss_m0}",
            f"dlv:{loss_sid}:event:{loss_e1_seq}",
            f"dlv:{loss_sid}:marker:{loss_m1}",
            f"dlv:{loss_sid}:event:{loss_e2_seq}",
        ]
        report.check(
            [call["delivery_id"] for call in lossy_client.ack_calls]
            == expected_loss_ack_ids,
            "6.4 ack targets after loss are the exact sequential current items "
            "(no skip, no positional collision)",
            [call["delivery_id"] for call in lossy_client.ack_calls],
        )
        loss_cursor = http_client.get_subscription("loss-duty")
        report.check(
            int(loss_cursor["ack_position"]) == 4,
            "6.4 the lost marker ack was durable: cursor is 4 after succession",
            loss_cursor,
        )
        replay_lost = http_client.ack(loss_sid, expected_loss_ack_ids[0])
        report.check(
            replay_lost.get("duplicate") is True
            and int(replay_lost["ack_position"]) == 4,
            "6.4 replaying the lost ack id after reconnect returns duplicate and does "
            "not move the cursor",
            replay_lost,
        )
        loss_rows = read_ack_log(http_server.db_path, loss_sid)
        report.check(
            [row["item_ref"] for row in loss_rows]
            == [ref for _, ref, _ in expected_loss_rules],
            "6.4 ack log confirms all four items in marker/interleaved order",
            loss_rows,
        )

        # New handoff backlog, then a real broker process restart.
        restart_chg = http_client.change_scope(loss_sid, {"channels": ["lrestart"]})
        restart_m2 = restart_chg["marker_id"]
        restart_e3 = http_client.publish(
            "lrestart", "LOSS-RESTART-1", event_id="loss-e3"
        )
        restart_e3_seq = int(restart_e3["commit_seq"])
        http_server.restart()
        restarted_client = BrokerClient(http_server.base_url, timeout=10.0)
        restart_health = restarted_client.health()
        restarted_sub = restarted_client.get_subscription("loss-duty")
        report.check(
            restart_health["status"] == "ok"
            and int(restarted_sub["ack_position"]) == 4
            and int(restarted_sub["scope_revision"]) == 3,
            "6.4 broker restart preserves the post-loss cursor and scope revision",
            {"health": restart_health, "sub": restarted_sub},
        )
        restart_worker = DutyWorker(
            restarted_client,
            name="loss-duty",
            scope={"channels": ["lold"]},
            poll_wait_seconds=0.05,
            max_items=2,
            output=lambda _line: None,
        )
        restart_worker.run_forever(reconnect_delay=0.0)
        restart_rules = [
            (record["kind"], record["item_ref"], record["scope"]["channels"])
            for record in restart_worker.rule_history
        ]
        report.check(
            restart_rules
            == [
                ("marker", f"marker:{restart_m2}", ["lrestart"]),
                ("event", f"event:{restart_e3_seq}", ["lrestart"]),
            ],
            "6.4 after broker restart the fresh duty continues at the first "
            "unconfirmed item and applies the new marker's rules",
            restart_rules,
        )
        report.check(
            [entry["delivery_id"] for entry in restart_worker.ack_history]
            == [
                f"dlv:{loss_sid}:marker:{restart_m2}",
                f"dlv:{loss_sid}:event:{restart_e3_seq}",
            ],
            "6.4 post-restart worker acknowledged the exact marker and event claimed",
            restart_worker.ack_history,
        )
        final_loss = restarted_client.next_delivery(loss_sid)
        final_loss_sub = restarted_client.get_subscription("loss-duty")
        report.check(
            final_loss["delivery"] is None
            and int(final_loss_sub["ack_position"]) == 6,
            "6.4 loss/reconnect/restart succession reaches the end with cursor 6",
            {"next": final_loss, "sub": final_loss_sub},
        )
        final_loss_rows = read_ack_log(http_server.db_path, loss_sid)
        report.check(
            [row["item_ref"] for row in final_loss_rows]
            == [ref for _, ref, _ in expected_loss_rules]
            + [f"marker:{restart_m2}", f"event:{restart_e3_seq}"],
            "6.4 full durable confirmation order across loss and restart",
            [row["item_ref"] for row in final_loss_rows],
        )
    finally:
        http_server.stop()


def run_tests(report: Report, runtime_dir: Path, main_server: ServerProcess, clean_server: ServerProcess) -> None:
    # ------------------------------------------------------------------ 1
    report.section("1. 本地模拟数据：三频道并发发布 + 值班订阅逐项投递")
    records = read_jsonl(ROOT / "data" / "simulated_events.jsonl")
    report.check(len(records) == 19, "simulated_events.jsonl contains 19 events", len(records))

    client = BrokerClient(main_server.base_url, timeout=20.0)
    channel_subs: dict[str, str] = {}
    for channel, name in [
        ("build", "selftest-build"),
        ("deploy", "selftest-deploy"),
        ("release", "selftest-release"),
    ]:
        sub = client.create_subscription(name=name, scope={"channels": [channel]})
        channel_subs[channel] = sub["subscription_id"]
        report.check(
            sub["commit_seq"] > 0 and sub["scope_revision"] == 1,
            f"subscription {name} created with durable commit sequence",
            sub,
        )

    def publish_record(record: dict[str, Any]) -> dict[str, Any]:
        return client.publish(
            str(record["channel"]),
            record.get("body", record.get("message", "")),
            event_type=str(record.get("event_type", "simulated.event")),
            headers=record.get("headers") if isinstance(record.get("headers"), dict) else None,
            event_id=record.get("event_id"),
            source="simulated-data",
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(publish_record, record) for record in records]
        publish_results = [future.result() for future in as_completed(futures)]

    report.check(len(publish_results) == len(records), "all concurrent publishes succeeded")
    sequences = [int(item["commit_seq"]) for item in publish_results]
    report.check(len(set(sequences)) == len(sequences), "concurrent commits have unique ordered sequences", sequences)
    report.check(
        all(item["matched_subscription_count"] == 1 for item in publish_results),
        "each simulated event matched exactly its prepared channel subscription",
        [(item["event_id"], item["matched_subscription_count"]) for item in publish_results],
    )
    report.check(
        all(item["logical_write_bytes"] > item["body_bytes"] for item in publish_results),
        "publish accounting includes body and fixed auxiliary fields",
    )

    records_by_id = {record["event_id"]: record for record in records}
    for channel in ("build", "deploy", "release"):
        items = drain_subscription(client, channel_subs[channel])
        markers = [item for item in items if item["kind"] == "marker"]
        events = [item for item in items if item["kind"] == "event"]
        expected_count = sum(1 for record in records if record["channel"] == channel)
        report.check(len(markers) == 1 and markers[0]["scope"]["channels"] == [channel],
                     f"{channel}: initial handoff marker carries scope {channel}")
        report.check(len(events) == expected_count,
                     f"{channel}: delivered exactly {expected_count} simulated events",
                     {"got": len(events), "expected": expected_count})
        report.check(
            [item["seq"] for item in events] == sorted(item["seq"] for item in events),
            f"{channel}: events delivered in commit order",
        )
        body_mismatches = []
        for item in events:
            expected_body = records_by_id[item["event_id"]]["body"]
            if item.get("body") != expected_body:
                body_mismatches.append(item["event_id"])
        report.check(not body_mismatches, f"{channel}: all event bodies match JSONL", body_mismatches)

    # ------------------------------------------------------------------ 2
    report.section("2. CLI 值班程序：真实 worker 进程消费标记和事件后确认")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONUNBUFFERED"] = "1"
    worker_log_path = runtime_dir / "cli-worker.log"
    worker_log_handle = worker_log_path.open("wb")
    worker_proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "broker.cli",
            "worker",
            "--url",
            main_server.base_url,
            "--name",
            "cli-duty-demo",
            "--channels",
            "cli-demo",
            "--max-items",
            "2",
            "--poll-wait",
            "0.1",
        ],
        cwd=str(ROOT),
        env=env,
        stdout=worker_log_handle,
        stderr=subprocess.STDOUT,
    )
    try:
        connected_deadline = time.monotonic() + 15.0
        worker_connected = False
        while time.monotonic() < connected_deadline:
            if worker_proc.poll() is not None:
                break
            if worker_log_path.exists() and "connected subscription=" in worker_log_path.read_text(
                encoding="utf-8", errors="replace"
            ):
                worker_connected = True
                break
            time.sleep(0.05)
        report.check(worker_connected, "CLI worker connected and ensured its subscription")

        cli_pub = client.publish("cli-demo", "CLI worker readable body", event_id="cli-demo-1")
        try:
            worker_proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            worker_proc.kill()
            worker_proc.wait(timeout=5)
            raise AssertionError("CLI worker did not exit after two items")
    finally:
        worker_log_handle.close()
        if worker_proc.poll() is None:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()
                worker_proc.wait(timeout=5)

    worker_output = worker_log_path.read_text(encoding="utf-8", errors="replace")
    print("    ---- CLI worker output ----")
    for line in worker_output.splitlines():
        print(f"    {line}")
    print("    ----------------------------")
    report.check(worker_proc.returncode == 0, "CLI worker exited successfully", worker_proc.returncode)
    report.check("HANDOFF" in worker_output and '"channels": ["cli-demo"]' in worker_output,
                 "CLI worker applied initial scope marker")
    report.check("cli-demo-1" in worker_output and "CLI worker readable body" in worker_output,
                 "CLI worker processed the published event")
    report.check("ACK dlv:sub_" in worker_output, "CLI worker acknowledged the exact delivery id")
    report.check(cli_pub["commit_seq"] > 0, "CLI test event has commit sequence")

    # ------------------------------------------------------------------ 3
    report.section("3. 范围变更交接、严格确认、重启前后提交顺序比较")
    order_sub = client.create_subscription(name="order-duty", scope={"channels": ["order"]})
    order_id = order_sub["subscription_id"]
    created_seq = int(order_sub["commit_seq"])

    old_event = client.publish("order", "OLD_ORDER_BODY", event_id="order-e1")
    scope_change = client.change_scope(order_id, {"channels": ["order", "extra"]})
    new_extra = client.publish("extra", "NEW_EXTRA_BODY", event_id="order-e2")
    new_order = client.publish("order", "NEW_ORDER_BODY", event_id="order-e3")

    report.check(
        created_seq < old_event["commit_seq"] < scope_change["commit_seq"]
        < new_extra["commit_seq"] < new_order["commit_seq"],
        "publish/scope results expose a strict commit ordering",
        {
            "created": created_seq,
            "old_event": old_event["commit_seq"],
            "scope_change": scope_change["commit_seq"],
            "new_extra": new_extra["commit_seq"],
            "new_order": new_order["commit_seq"],
        },
    )

    first = client.next_delivery(order_id)["delivery"]
    report.check(
        first["kind"] == "marker" and first["seq"] == created_seq
        and first["position"] == 1 and first["scope"]["channels"] == ["order"],
        "first stream item is the creation handoff marker with old scope",
        first,
    )

    wrong_delivery_id = f"dlv:{order_id}:999"
    try:
        client.ack(order_id, wrong_delivery_id)
        report.check(False, "ack for a non-current item is rejected")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "ack_not_current",
            "confirmation only affects the requested current delivery item",
            exc.payload,
        )

    repeated = client.next_delivery(order_id)["delivery"]
    report.check(
        repeated["delivery_id"] == first["delivery_id"],
        "calling next before ack returns the same current item",
    )
    ack_first = client.ack(order_id, first["delivery_id"])
    report.check(ack_first["ack_position"] == 1, "acknowledging marker advances cursor to 1")

    old_delivery = client.next_delivery(order_id)["delivery"]
    report.check(
        old_delivery["kind"] == "event"
        and old_delivery["seq"] == old_event["commit_seq"]
        and old_delivery["body"] == "OLD_ORDER_BODY",
        "old-scope backlog event is delivered before the scope-change marker",
        old_delivery,
    )

    commits_before = client.commit_log(limit=1000)
    snapshot_before = runtime_dir / "commit_before_restart.json"
    snapshot_before.write_text(json.dumps(commits_before, ensure_ascii=False, indent=2), encoding="utf-8")
    max_seq_before = max(int(item["seq"]) for item in commits_before)

    main_server.restart()
    restarted = BrokerClient(main_server.base_url, timeout=10.0)
    health = restarted.health()
    report.check(
        health["status"] == "ok" and int(health["commit_seq"]) == new_order["commit_seq"],
        "broker restarted and SQLite commit sequence survived",
        health,
    )
    persisted_sub = restarted.get_subscription(order_id)
    report.check(
        persisted_sub["ack_position"] == 1
        and int(persisted_sub["created_seq"]) == created_seq
        and persisted_sub["scope_revision"] == 2,
        "subscription cursor and scope revision survived restart",
        persisted_sub,
    )

    resumed = restarted.next_delivery(order_id)["delivery"]
    report.check(
        resumed["delivery_id"] == f"dlv:{order_id}:event:{old_event['commit_seq']}"
        and resumed["position"] == 2
        and resumed["seq"] == old_event["commit_seq"]
        and resumed["body"] == "OLD_ORDER_BODY"
        and resumed["scope"] == {"channels": ["order"], "prefixes": []}
        and resumed["matched_marker_id"] == first["marker_id"],
        "after reconnect/restart delivery resumes at first unacknowledged item "
        "with its stable id and the historical scope it matched under",
        resumed,
    )
    report.check(restarted.ack(order_id, resumed["delivery_id"])["ack_position"] == 2,
                 "resumed old event can be acknowledged")

    marker_delivery = restarted.next_delivery(order_id)["delivery"]
    report.check(
        marker_delivery["kind"] == "marker"
        and marker_delivery["marker_id"] == scope_change["marker_id"]
        and marker_delivery["seq"] == scope_change["commit_seq"]
        and sorted(marker_delivery["scope"]["channels"]) == ["extra", "order"],
        "scope-change marker is delivered in stream order with the new scope",
        marker_delivery,
    )
    restarted.ack(order_id, marker_delivery["delivery_id"])

    extra_delivery = restarted.next_delivery(order_id)["delivery"]
    report.check(
        extra_delivery["event_id"] == "order-e2" and extra_delivery["body"] == "NEW_EXTRA_BODY",
        "event committed after marker uses the new scope",
        extra_delivery,
    )
    restarted.ack(order_id, extra_delivery["delivery_id"])

    order_delivery = restarted.next_delivery(order_id)["delivery"]
    report.check(order_delivery["event_id"] == "order-e3", "later matching order event delivered")
    restarted.ack(order_id, order_delivery["delivery_id"])
    empty_after_backlog = restarted.next_delivery(order_id)
    report.check(empty_after_backlog["delivery"] is None and empty_after_backlog["ack_position"] == 5,
                 "strict sequential stream reaches empty after five items")

    post_scope = restarted.change_scope(order_id, {"channels": ["order", "extra", "later"]})
    post_event = restarted.publish("later", "AFTER_RESTART_BODY", event_id="order-e4")
    report.check(
        int(post_scope["commit_seq"]) == int(new_order["commit_seq"]) + 1
        and int(post_event["commit_seq"]) == int(post_scope["commit_seq"]) + 1,
        "commit ordering continues monotonically after restart",
        {"post_scope": post_scope["commit_seq"], "post_event": post_event["commit_seq"]},
    )

    commits_after = restarted.commit_log(limit=1000)
    snapshot_after = runtime_dir / "commit_after_restart.json"
    snapshot_after.write_text(json.dumps(commits_after, ensure_ascii=False, indent=2), encoding="utf-8")
    before_map = {int(item["seq"]): item for item in commits_before}
    after_map = {int(item["seq"]): item for item in commits_after}
    historical_ok = all(
        seq in after_map
        and after_map[seq]["kind"] == before_map[seq]["kind"]
        and after_map[seq]["ref"] == before_map[seq]["ref"]
        for seq in (created_seq, old_event["commit_seq"], scope_change["commit_seq"],
                    new_extra["commit_seq"], new_order["commit_seq"])
    )
    report.check(historical_ok, "before/after restart commit results compare unchanged by sequence")
    report.check(max(after_map) > max_seq_before and post_scope["commit_seq"] in after_map,
                 "post-restart commits are visible in durable commit log")
    print(f"    commit snapshots: {snapshot_before} / {snapshot_after}")

    remaining = drain_subscription(restarted, order_id)
    report.check(
        [item["kind"] for item in remaining] == ["marker", "event"]
        and remaining[1]["event_id"] == "order-e4",
        "post-restart handoff marker and event are drained in order",
        [item["kind"] for item in remaining],
    )
    named_order = restarted.get_subscription("order-duty")
    report.check(
        named_order["subscription_id"] == order_id and named_order["ack_position"] == 7,
        "stable subscription name resolves to the same durable cursor",
        named_order,
    )

    # ------------------------------------------------------------------ 4
    report.section("4. 本地清理：部分回收后独立客户端仍可发布和确认，离线正文保留")
    clean_client = BrokerClient(clean_server.base_url, timeout=20.0)

    done_sub = clean_client.create_subscription(name="clean-done", scope={"channels": ["recycle"]})
    done_id = done_sub["subscription_id"]
    fixed_recycle_body = "R" * 256
    for index in range(8):
        clean_client.publish("recycle", fixed_recycle_body, event_id=f"recycle-{index:02d}")
    done_items = drain_subscription(clean_client, done_id)
    report.check(len(done_items) == 9, "done subscription processed marker + 8 events", len(done_items))

    offline_sub = clean_client.create_subscription(name="clean-offline", scope={"channels": ["offline"]})
    offline_id = offline_sub["subscription_id"]
    offline_bodies = [f"OFFLINE-{index}-" + ("O" * 64) for index in range(3)]
    for index, body in enumerate(offline_bodies):
        clean_client.publish("offline", body, event_id=f"offline-{index:02d}")

    before_cleanup = clean_client.cleanup_report()
    report.check(before_cleanup["reclaimable_remaining"] >= 8,
                 "drained recycle bodies are reclaimable", before_cleanup)
    report.check(before_cleanup["retained_needed_bodies"] >= 3,
                 "offline subscription still needs its bodies", before_cleanup)

    partial = clean_client.cleanup(batch_size=3, max_batches=1)
    report.check(
        partial["deleted_bodies"] == 3
        and partial["batches"] == 1
        and partial["reclaimable_remaining"] == 5,
        "a partial cleanup round deletes some bodies and leaves recyclable bodies",
        partial,
    )

    def count_db(sql: str, params: tuple[Any, ...] = ()) -> int:
        conn = sqlite3.connect(str(clean_server.db_path), timeout=10)
        try:
            return int(conn.execute(sql, params).fetchone()[0])
        finally:
            conn.close()

    deleted_recycle = count_db(
        "SELECT COUNT(*) FROM events WHERE channel = 'recycle' AND body_deleted = 1"
    )
    stored_recycle = count_db(
        "SELECT COUNT(*) FROM events WHERE channel = 'recycle' AND body_deleted = 0 AND body IS NOT NULL"
    )
    stored_offline = count_db(
        "SELECT COUNT(*) FROM events WHERE channel = 'offline' AND body_deleted = 0 AND body IS NOT NULL"
    )
    report.check(deleted_recycle == 3 and stored_recycle == 5 and stored_offline == 3,
                 "SQLite state shows partial deletion and untouched offline bodies",
                 {"deleted_recycle": deleted_recycle, "stored_recycle": stored_recycle,
                  "stored_offline": stored_offline})

    background_result: dict[str, Any] = {}

    def background_cleanup() -> None:
        try:
            background_result["report"] = clean_client.cleanup(
                batch_size=1, max_batches=100, batch_delay_seconds=0.1
            )
        except Exception as exc:  # noqa: BLE001
            background_result["error"] = repr(exc)

    cleanup_thread = threading.Thread(target=background_cleanup, name="background-cleanup")
    cleanup_thread.start()
    time.sleep(0.05)

    independent = BrokerClient(clean_server.base_url, timeout=20.0)
    independent_sub = independent.create_subscription(
        name="independent-during-cleanup", scope={"channels": ["independent"]}
    )
    independent_id = independent_sub["subscription_id"]
    independent_pub = independent.publish(
        "independent", "INDEPENDENT_CLIENT_DURING_CLEANUP", event_id="independent-cleanup-1"
    )
    independent_marker = independent.next_delivery(independent_id)["delivery"]
    independent.ack(independent_id, independent_marker["delivery_id"])
    independent_event = independent.next_delivery(independent_id)["delivery"]
    independent_ack = independent.ack(independent_id, independent_event["delivery_id"])
    report.check(
        independent_event["body"] == "INDEPENDENT_CLIENT_DURING_CLEANUP"
        and independent_ack["ack_position"] == 2,
        "an independent client can publish and strictly acknowledge while cleanup is pending/running",
        {"publish_seq": independent_pub["commit_seq"], "ack": independent_ack},
    )

    cleanup_thread.join(timeout=20)
    report.check(not cleanup_thread.is_alive(), "background incremental cleanup finished")
    report.check("error" not in background_result, "background cleanup did not fail", background_result)

    final_cleanup = clean_client.cleanup()
    final_report = clean_client.cleanup_report()
    print(f"    partial cleanup: {json.dumps(partial, ensure_ascii=False, sort_keys=True)}")
    print(f"    final cleanup:   {json.dumps(final_cleanup, ensure_ascii=False, sort_keys=True)}")
    report.check(final_report["retained_needed_bodies"] >= 3,
                 "final cleanup still retains every offline-needed body", final_report)
    report.check(count_db(
        "SELECT COUNT(*) FROM events WHERE channel = 'offline' AND body_deleted = 1"
    ) == 0, "no offline body was deleted")

    offline_marker = clean_client.next_delivery(offline_id, wait_seconds=0.0)["delivery"]
    report.check(offline_marker["kind"] == "marker", "offline subscriber first receives its marker")
    clean_client.ack(offline_id, offline_marker["delivery_id"])
    offline_first = clean_client.next_delivery(offline_id, wait_seconds=0.0)["delivery"]
    report.check(
        offline_first["event_id"] == "offline-00" and offline_first["body"] == offline_bodies[0],
        "offline subscription can still read a retained body after cleanup",
        offline_first,
    )
    clean_client.ack(offline_id, offline_first["delivery_id"])

    # ------------------------------------------------------------------ 5
    report.section("5. 固定正文下，发布逻辑写字节上界与匹配订阅数无关")
    fixed_body = "fixed-byte-boundary-" + ("x" * 512)
    fixed_body_bytes = len(fixed_body.encode("utf-8"))
    measured: dict[int, int] = {}
    breakdowns: dict[int, dict[str, int]] = {}
    for subscriber_count in (1, 32, 64):
        byte_db = runtime_dir / f"byte-bound-{subscriber_count}.db"
        broker = Broker(str(byte_db))
        try:
            for index in range(subscriber_count):
                broker.create_subscription(
                    name=f"bench-duty-{subscriber_count}-{index:02d}",
                    scope={"channels": ["bench"]},
                )
            measured_result = broker.publish_event(
                "bench", fixed_body, event_id="byte-bench-fixed"
            )
            measured[subscriber_count] = int(measured_result["logical_write_bytes"])
            breakdowns[subscriber_count] = measured_result["write_accounting"][
                "field_bytes_breakdown"
            ]
            report.check(
                measured_result["matched_subscription_count"] == subscriber_count,
                f"benchmark publish matched {subscriber_count} subscriptions",
            )
        finally:
            broker.close()

    print("    subscriber_count -> logical_write_bytes")
    for count in sorted(measured):
        print(f"      {count:3d} -> {measured[count]} bytes (fixed body={fixed_body_bytes})")
    for count, write_bytes in measured.items():
        report.check(
            write_bytes <= fixed_body_bytes + 256,
            f"N={count}: write bytes {write_bytes} <= body {fixed_body_bytes} + fixed overhead 256",
        )
    report.check(
        measured[1] == measured[32] == measured[64],
        "same fixed body and metadata produce identical publish write bytes at 1/32/64 matches",
        measured,
    )
    publish_fields = set(breakdowns[64])
    report.check(
        all(not name.startswith(("subscriptions.", "scope_markers.", "ack_log.")) for name in publish_fields),
        "publish transaction writes no per-matching-subscription rows/fields",
        sorted(publish_fields),
    )

    # ------------------------------------------------------------------ 6
    run_handoff_interleaving(report, runtime_dir)

    elapsed = report.elapsed()
    print(f"\n[selftest] ALL CHECKS PASSED: {report.passed} checks in {elapsed:.2f}s")
    print(f"[selftest] runtime directory (databases/logs/snapshots): {runtime_dir}")
    if elapsed >= 80:
        raise AssertionError(f"self-test took {elapsed:.2f}s, must be under 80s")


def main() -> int:
    runtime_dir = Path(tempfile.mkdtemp(prefix="broker-selftest-"))
    report = Report()
    print("[selftest] Local message broker end-to-end test")
    print(f"[selftest] project root: {ROOT}")
    print(f"[selftest] runtime dir: {runtime_dir}")

    main_server = ServerProcess(runtime_dir / "main.db", free_port())
    clean_server = ServerProcess(runtime_dir / "cleanup.db", free_port())
    try:
        main_server.start()
        clean_server.start()
        run_tests(report, runtime_dir, main_server, clean_server)
    except Exception as exc:
        import traceback

        traceback.print_exc()
        print(f"\n[selftest] TEST FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        main_server.stop()
        clean_server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
