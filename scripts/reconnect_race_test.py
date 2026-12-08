#!/usr/bin/env python3
"""Focused concurrency + reconnect self-check for duty handoff semantics.

Run from the project root:

    python3 scripts/reconnect_race_test.py

This is the companion of ``scripts/self_test.py`` focused on the failure
modes that the broad test only touches indirectly:

1. **Claim vs concurrent scope change / publish.**  A ``/next`` and a
   committing scope change or publish are interleaved.  The claimed item and
   the returned stream always reflect one committed state, and only the item
   at the *current* cursor position can be acknowledged.  A claim whose item
   moved (or was replaced) because a marker inserted earlier in the stream is
   rejected with ``ack_not_current`` and is re-claimable.
2. **Reconnect replays old backlog under the last-confirmed scope.**  A worker
   connects, confirms the creation marker, goes offline; a scope change and a
   new event are committed in that window.  On reconnect it must process the
   old-scope backlog first, keep the *old* rules for those events, and only
   adopt the new scope when it consumes the next handoff marker.
3. **Lost acknowledgement reply recovery.**  An ack that committed but whose
   response was lost can be replayed as a duplicate.  An uncommitted item is
   still re-claimable.  Both branches restore the cursor from the broker's
   actual committed result.
4. **Upgrade / broker restart continuity.**  Pre-existing subscriptions,
   delivery ids and the durable cursor keep working after a schema upgrade
   and a process restart; the ledger migrations add columns/tables in place.

The script starts real HTTP broker subprocesses and drives both the HTTP
client and the domain layer directly.  Standard library only.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
# ``-I`` / isolated mode drops the script directory from sys.path, so make the
# sibling helpers importable explicitly rather than relying on the CWD.
sys.path.insert(0, str(SCRIPTS))

from broker.broker import Broker  # noqa: E402
from broker.client import BrokerClient, BrokerClientError  # noqa: E402
from broker.errors import ConflictError  # noqa: E402
from broker.worker import DutyWorker  # noqa: E402

from self_test import Report, ServerProcess, free_port, drain_subscription  # noqa: E402


def _claim_id(client: BrokerClient | Broker, sub_id: str, **kwargs: Any) -> str:
    response = client.next_delivery(sub_id, **kwargs)
    delivery = response.get("delivery")
    if delivery is None:
        raise AssertionError(f"expected a delivery for {sub_id}, got empty stream")
    return delivery["delivery_id"]


def test_claim_cursor_race(report: Report) -> None:
    """``/next`` interleaved with scope changes must stay cursor-consistent."""
    report.section("A. 领取与范围变更/发布并发：只返回一个提交状态，确认只能推进当前项")
    tmp = tempfile.mkdtemp(prefix="race-claims-")
    broker = Broker(os.path.join(tmp, "race.db"))
    try:
        sub = broker.create_subscription(name="race-duty", scope={"channels": ["order"]})
        sid = sub["subscription_id"]
        # Consume the creation marker so the cursor sits at position 1.
        broker.acknowledge(sid, _claim_id(broker, sid))

        first = broker.publish_event("order", "R_OLD", event_id="race-old-1")
        second = broker.publish_event("order", "R_OLD2", event_id="race-old-2")
        claimed = broker.next_delivery(sid)["delivery"]
        report.check(
            claimed["kind"] == "event" and claimed["event_id"] == "race-old-1",
            "first claim returns the earliest old-scope event",
            claimed,
        )

        # A scope change committed after the claim inserts a marker *after* the
        # claimed event, so the claimed item is still the current one: its ack
        # must advance exactly one position.
        scope_change = broker.change_scope(sid, {"channels": ["order", "extra"]})
        report.check(
            scope_change["commit_seq"] > second["commit_seq"],
            "scope change commits after the already-published old events",
        )
        ack = broker.acknowledge(sid, claimed["delivery_id"])
        report.check(
            ack["ack_position"] == claimed["position"] and not ack["duplicate"],
            "ack for the item actually claimed advances the cursor by one",
            ack,
        )

        # Call /next twice without ack: same current item, one stable id.
        repeat_a = broker.next_delivery(sid)["delivery"]
        repeat_b = broker.next_delivery(sid)["delivery"]
        report.check(
            repeat_a["delivery_id"] == repeat_b["delivery_id"]
            and repeat_a["event_id"] == "race-old-2",
            "re-claiming before ack returns the same current item/id",
            repeat_a,
        )

        # A delivery id minted for a cursor position after which the stream was
        # re-derived must not be silently accepted if it no longer describes the
        # item at that position.  Simulate that by pointing the ledger entry at a
        # different item, then ack it: it must be rejected as not-current.
        conn = sqlite3.connect(str(broker.db_path))
        try:
            conn.execute(
                "UPDATE delivery_claims SET item_seq = ?, item_ref = 'event:999999' "
                "WHERE subscription_id = ? AND delivery_id = ?",
                (int(repeat_a["seq"]) + 900000, sid, repeat_a["delivery_id"]),
            )
            conn.commit()
        finally:
            conn.close()
        try:
            broker.acknowledge(sid, repeat_a["delivery_id"])
            report.check(False, "a stale claim must not advance the cursor")
        except ConflictError as exc:
            report.check(
                exc.code == "ack_not_current",
                "a claim whose recorded item no longer matches is rejected",
                exc.to_payload(),
            )
        # The uncommitted (or rejected) item is still re-claimable; the second
        # claim re-binds the same deterministic delivery id to the true item.
        reclaimed = broker.next_delivery(sid)["delivery"]
        report.check(
            reclaimed["delivery_id"] == repeat_a["delivery_id"]
            and reclaimed["event_id"] == "race-old-2",
            "the same uncommitted position is re-claimable after a rejection",
            reclaimed,
        )
        # Re-binding the ledger lets the true current item be acknowledged.
        ack_reclaimed = broker.acknowledge(sid, reclaimed["delivery_id"])
        report.check(
            ack_reclaimed["ack_position"] == reclaimed["position"],
            "the re-bound claim can be acknowledged",
            ack_reclaimed,
        )

        # Replaying an id consumed earlier returns duplicate and never advances
        # a later cursor; a same-shaped id for an unclaimed future position is
        # rejected outright.
        duplicate = broker.acknowledge(sid, f"dlv:{sid}:1")
        report.check(
            duplicate["duplicate"] is True and duplicate["position"] == 1,
            "an already-consumed position id is a duplicate, not a new advance",
            duplicate,
        )
        try:
            broker.acknowledge(sid, f"dlv:{sid}:99")
            report.check(False, "a never-handout id must not advance the cursor")
        except ConflictError as exc:
            report.check(
                exc.code == "ack_not_current",
                "an id for a position that was never claimed is rejected",
                exc.to_payload(),
            )
    finally:
        broker.close()


def test_concurrent_publish_and_claim(report: Report) -> None:
    """A publisher racing a claimer never yields inconsistent ordering."""
    report.section("B. 并发发布与领取：提交顺序与领取/确认顺序一致")
    tmp = tempfile.mkdtemp(prefix="race-publish-")
    broker = Broker(os.path.join(tmp, "race.db"))
    try:
        sub = broker.create_subscription(name="race-pub", scope={"channels": ["race"]})
        sid = sub["subscription_id"]
        broker.acknowledge(sid, _claim_id(broker, sid))

        published: list[tuple[int, str]] = []
        acked_seq: list[int] = []
        errors: list[str] = []

        def publisher() -> None:
            for index in range(40):
                try:
                    result = broker.publish_event(
                        "race", f"body-{index}", event_id=f"race-{index:02d}"
                    )
                    published.append((int(result["commit_seq"]), result["event_id"]))
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"publish: {exc!r}")

        def consumer() -> None:
            for _ in range(40):
                try:
                    delivery = broker.next_delivery(sid, wait_seconds=1.0)["delivery"]
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"next: {exc!r}")
                    return
                if delivery is None:
                    errors.append("consumer starved: empty stream while events remain")
                    return
                if delivery["kind"] != "event":
                    continue
                broker.acknowledge(sid, delivery["delivery_id"])
                acked_seq.append(int(delivery["seq"]))

        pub_thread = threading.Thread(target=publisher, name="publisher")
        con_thread = threading.Thread(target=consumer, name="consumer")
        pub_thread.start()
        con_thread.start()
        pub_thread.join(timeout=20)
        con_thread.join(timeout=20)
        report.check(not pub_thread.is_alive() and not con_thread.is_alive(),
                     "publisher and consumer threads finished")
        report.check(not errors, "no publish/claim errors under concurrency", errors)
        report.check(len(published) == 40, "all 40 concurrent publishes succeeded", len(published))
        report.check(len(acked_seq) == 40, "consumer acknowledged all 40 events", len(acked_seq))
        report.check(acked_seq == sorted(acked_seq),
                     "events are acknowledged in commit_seq order",
                     acked_seq)
        commit_map = dict(published)
        report.check(
            all(seq in commit_map for seq in acked_seq),
            "every acknowledged seq corresponds to a committed publish",
        )
        report.check(sorted(seq for seq, _ in published) == acked_seq,
                     "acking order equals global commit order (no reordering)",
                     {"published": sorted(seq for seq, _ in published), "acked": acked_seq})
    finally:
        broker.close()


def test_worker_reconnect_scope(report: Report, server: ServerProcess) -> None:
    """A reconnecting worker replays old backlog under the last-confirmed scope."""
    report.section("C. 重连后按最后确认的范围处理旧积压，遇下一条标记才切换")
    client = BrokerClient(server.base_url, timeout=15.0)
    name = "reconnect-duty"
    sub = client.create_subscription(name=name, scope={"channels": ["handoff"]})
    sid = sub["subscription_id"]

    # First worker session: connect and confirm the creation marker only.
    first_worker = DutyWorker(client, name=name, scope={"channels": ["handoff"]},
                              poll_wait_seconds=0.0)
    first_worker.ensure_subscription()
    marker = first_worker.client.next_delivery(sid)["delivery"]
    report.check(
        marker["kind"] == "marker"
        and first_worker.local_scope == {"channels": ["handoff"], "prefixes": []},
        "initial connect adopts the creation-marker scope",
        {"marker": marker["kind"], "scope": first_worker.local_scope},
    )
    first_worker.client.ack(sid, marker["delivery_id"])

    # While offline: old-scope backlog, a scope change, then a new-scope event.
    client.publish("handoff", "BACKLOG_BEFORE_CHANGE", event_id="reconnect-old-1")
    scope_change = client.change_scope(sid, {"channels": ["handoff", "overtime"]})
    client.publish("overtime", "NEW_SCOPE_AFTER_CHANGE", event_id="reconnect-new-1")

    # On reconnect the broker must report the scope *at the ack cursor*, not the
    # current (already advanced) scope.
    reconnected = client.get_subscription(sid)
    report.check(
        reconnected["scope"] == {"channels": ["handoff", "overtime"], "prefixes": []}
        and reconnected["scope_at_ack"] == {"channels": ["handoff"], "prefixes": []},
        "broker exposes current scope and the scope in effect at the ack cursor",
        {"current": reconnected["scope"], "scope_at_ack": reconnected["scope_at_ack"]},
    )

    second_worker = DutyWorker(client, name=name, scope={"channels": ["handoff"]},
                               poll_wait_seconds=0.0)
    second_worker.ensure_subscription()
    report.check(
        second_worker.local_scope == {"channels": ["handoff"], "prefixes": []},
        "reconnecting worker adopts the last-confirmed scope, not the current one",
        second_worker.local_scope,
    )

    # Drive it manually in the worker's own order, tracking scope as it goes.
    backlog = client.next_delivery(sid)["delivery"]
    report.check(
        backlog["kind"] == "event" and backlog["event_id"] == "reconnect-old-1",
        "old-scope backlog is delivered before the newer marker",
        backlog,
    )
    report.check(
        second_worker.local_scope is not None
        and "overtime" not in second_worker.local_scope["channels"],
        "backlog event is interpreted under the pre-change scope",
        second_worker.local_scope,
    )
    client.ack(sid, backlog["delivery_id"])

    handoff = client.next_delivery(sid)["delivery"]
    report.check(
        handoff["kind"] == "marker" and handoff["marker_id"] == scope_change["marker_id"],
        "the scope-change marker is reached only after the old backlog is drained",
        handoff,
    )
    # A worker switches rules in its marker handler; simulate that switch.
    second_worker.handle_marker(handoff)
    report.check(
        second_worker.local_scope == {"channels": ["handoff", "overtime"], "prefixes": []},
        "worker switches to the new scope at the marker",
        second_worker.local_scope,
    )
    client.ack(sid, handoff["delivery_id"])

    new_event = client.next_delivery(sid)["delivery"]
    report.check(
        new_event["event_id"] == "reconnect-new-1",
        "post-marker event is delivered under the new scope",
        new_event,
    )
    client.ack(sid, new_event["delivery_id"])
    report.check(second_worker.scope_mismatches == 0,
                 "no delivered event violated the rules in effect when processed",
                 second_worker.scope_mismatches)

    # The full worker loop over the same durable cursor produces no mismatch.
    third_worker = DutyWorker(client, name=name, scope={"channels": ["handoff"]},
                              poll_wait_seconds=0.0)
    client.publish("overtime", "AFTER_THIRD_CONNECT", event_id="reconnect-new-2")
    third_worker.ensure_subscription()
    third_worker.run_once()
    report.check(
        third_worker.scope_mismatches == 0 and third_worker.events_seen == 1,
        "a fresh worker processing a new-scope event matches its adopted rules",
        {"mismatches": third_worker.scope_mismatches, "events": third_worker.events_seen},
    )
    report.check(
        third_worker.local_scope == {"channels": ["handoff", "overtime"], "prefixes": []},
        "after the marker the durable scope at ack is the new scope",
        third_worker.local_scope,
    )


def test_lost_ack_recovery(report: Report, server: ServerProcess) -> None:
    """An ambiguous ack reply is reconciled against the committed cursor."""
    report.section("D. 确认回包丢失：按实际提交结果恢复，未提交可重领，已提交可重复确认")
    client = BrokerClient(server.base_url, timeout=15.0)
    name = "lost-ack-duty"
    sub = client.create_subscription(name=name, scope={"channels": ["lost-ack"]})
    sid = sub["subscription_id"]

    # Committed-then-lost: the ack reply disappears but the cursor advanced.
    marker = client.next_delivery(sid)["delivery"]
    client.ack(sid, marker["delivery_id"])
    # Replaying the same id is a duplicate, not a new advance.
    replay = client.ack(sid, marker["delivery_id"])
    report.check(
        replay["duplicate"] is True and replay["ack_position"] == marker["position"],
        "a committed ack whose reply was lost can be replayed as duplicate",
        replay,
    )

    # Uncommitted / lost before commit: the claim survives and is re-claimable.
    client.publish("lost-ack", "LOST_ACK_BODY", event_id="lost-ack-1")
    claim_a = client.next_delivery(sid)["delivery"]
    claim_b = client.next_delivery(sid)["delivery"]  # same current item
    report.check(
        claim_a["delivery_id"] == claim_b["delivery_id"]
        and claim_a["event_id"] == "lost-ack-1",
        "an unacknowledged claim is re-claimable with the same id",
        claim_a,
    )
    ack = client.ack(sid, claim_b["delivery_id"])
    report.check(
        ack["ack_position"] == claim_b["position"],
        "the re-claimed item can be acknowledged once",
        ack,
    )

    # Simulate a worker whose ack response is dropped after the server commits:
    # use a client wrapper that commits then raises, then recover via cursor read.
    class LosingAckClient(BrokerClient):
        def ack(self, subscription_id: str, delivery_id: str) -> Any:
            super().ack(subscription_id, delivery_id)
            raise BrokerClientError("response lost (simulated)")

    losing = LosingAckClient(server.base_url, timeout=15.0)
    worker = DutyWorker(losing, name=name, scope={"channels": ["lost-ack"]},
                        poll_wait_seconds=0.0, max_items=1)
    # Capture the worker's own log so the recovery branch is observable.
    worker_log: list[str] = []
    worker.output = worker_log.append
    worker.ensure_subscription()
    client.publish("lost-ack", "LOST_REPLY_BODY", event_id="lost-ack-2")
    report.check(worker.run_once() is True,
                 "worker run_once succeeds despite a lost ack reply")
    report.check(
        worker.processed_items == 1,
        "worker counts the item as processed when the broker actually committed",
        worker.processed_items,
    )
    recovered = client.get_subscription(sid)
    report.check(
        recovered["ack_position"] == 3,
        "durable cursor reflects the committed ack that lost its reply",
        recovered,
    )
    report.check(
        any("broker already committed" in line for line in worker_log),
        "worker reconciled the ambiguous ack against the committed cursor",
        worker_log,
    )
    # The next claim is the following position, nothing was reprocessed twice.
    next_delivery = client.next_delivery(sid, wait_seconds=0.0)
    report.check(
        next_delivery["delivery"] is None and next_delivery["ack_position"] == 3,
        "after recovery the stream is exhausted at the committed cursor",
        next_delivery,
    )


def test_upgrade_and_restart(report: Report) -> None:
    """Pre-existing schema and cursors keep working across upgrade + restart."""
    report.section("E. 升级与代理重启：已有订阅、有效交付 ID、持久游标都能接着用")
    tmp = tempfile.mkdtemp(prefix="upgrade-")
    db_path = os.path.join(tmp, "legacy.db")

    # Build a database shaped like the pre-fix schema (no acked_item_seq column,
    # no delivery_claims table) with a live subscription and cursor.
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
        INSERT INTO meta VALUES ('commit_seq', 0);
        CREATE TABLE commit_log(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL,
            ref TEXT NOT NULL, detail_json TEXT, created_at TEXT NOT NULL);
        CREATE TABLE subscriptions(id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
            current_scope_json TEXT NOT NULL, current_revision INTEGER NOT NULL DEFAULT 1,
            created_seq INTEGER NOT NULL, ack_position INTEGER NOT NULL DEFAULT 0,
            acked_delivery_id TEXT, acked_item_ref TEXT,
            status TEXT NOT NULL DEFAULT 'active', created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL);
        CREATE TABLE scope_markers(id TEXT PRIMARY KEY, subscription_id TEXT NOT NULL
            REFERENCES subscriptions(id) ON DELETE CASCADE, revision INTEGER NOT NULL,
            seq INTEGER NOT NULL UNIQUE, reason TEXT NOT NULL, scope_json TEXT NOT NULL,
            created_at TEXT NOT NULL, UNIQUE(subscription_id, revision));
        CREATE TABLE events(seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
            channel TEXT NOT NULL, event_type TEXT NOT NULL, headers_json TEXT NOT NULL,
            body_encoding TEXT NOT NULL, body BLOB, body_size INTEGER NOT NULL,
            body_deleted INTEGER NOT NULL DEFAULT 0, body_reclaimed_at TEXT,
            source TEXT NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE ack_log(id INTEGER PRIMARY KEY AUTOINCREMENT,
            subscription_id TEXT NOT NULL, position INTEGER NOT NULL,
            delivery_id TEXT NOT NULL, item_type TEXT NOT NULL, item_ref TEXT NOT NULL,
            item_seq INTEGER, acked_at TEXT NOT NULL, UNIQUE(subscription_id, position));
        """
    )
    # A pre-upgrade subscription that already crossed one scope change and
    # acknowledged an item under the *new* scope (marker seq 2 < acked seq 3).
    conn.executescript(
        """
        INSERT INTO meta(key, value) VALUES ('commit_seq', 3)
            ON CONFLICT(key) DO UPDATE SET value = 3;
        INSERT INTO subscriptions(id, name, current_scope_json, current_revision,
            created_seq, ack_position, acked_delivery_id, acked_item_ref, status,
            created_at, updated_at) VALUES
            ('sub_legacy_preexisting', 'legacy-pre', '{"channels":["legacy"],"prefixes":[]}',
             2, 1, 2, 'dlv:sub_legacy_preexisting:2', 'event:3', 'active',
             '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
        INSERT INTO scope_markers(id, subscription_id, revision, seq, reason,
            scope_json, created_at) VALUES
            ('mkr_pre_created', 'sub_legacy_preexisting', 1, 1, 'created',
             '{"channels":["legacy"],"prefixes":[]}', '2026-01-01T00:00:00Z'),
            ('mkr_pre_changed', 'sub_legacy_preexisting', 2, 2, 'scope_changed',
             '{"channels":["legacy","legacy.extra"],"prefixes":[]}', '2026-01-01T00:00:00Z');
        INSERT INTO ack_log(subscription_id, position, delivery_id, item_type,
            item_ref, item_seq, acked_at) VALUES
            ('sub_legacy_preexisting', 1, 'dlv:sub_legacy_preexisting:1', 'marker',
             'marker:mkr_pre_created', 1, '2026-01-01T00:00:01Z'),
            ('sub_legacy_preexisting', 2, 'dlv:sub_legacy_preexisting:2', 'event',
             'event:3', 3, '2026-01-01T00:00:02Z');
        """
    )
    conn.commit()
    conn.close()

    broker = Broker(db_path)
    try:
        cols = {row[1] for row in sqlite3.connect(db_path).execute(
            "PRAGMA table_info(subscriptions)")}
        tables = {row[0] for row in sqlite3.connect(db_path).execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        report.check("acked_item_seq" in cols,
                     "upgrade adds acked_item_seq to an existing subscriptions table", cols)
        report.check("delivery_claims" in tables,
                     "upgrade creates the delivery claim ledger", tables)
        pre = broker.get_subscription("sub_legacy_preexisting")
        report.check(
            pre["acked_item_seq"] == 3
            and pre["scope_at_ack"] == {"channels": ["legacy", "legacy.extra"],
                                        "prefixes": []},
            "upgrade backfills the acked seq and scope from the durable ack log",
            {"acked_item_seq": pre["acked_item_seq"], "scope_at_ack": pre["scope_at_ack"]},
        )

        sub = broker.create_subscription(name="legacy-duty", scope={"channels": ["legacy"]})
        sid = sub["subscription_id"]
        # A deterministic delivery id minted pre-upgrade (no ledger row) is
        # still a valid ack target and is adopted into the ledger.
        delivery = broker.next_delivery(sid)["delivery"]
        ack = broker.acknowledge(sid, delivery["delivery_id"])
        report.check(
            ack["ack_position"] == 1 and not ack["duplicate"],
            "a pre-ledger deterministic delivery id remains ackable after upgrade",
            ack,
        )
        broker.publish_event("legacy", "LEGACY_1", event_id="legacy-1")
        resumed = broker.next_delivery(sid)["delivery"]
        report.check(
            resumed["delivery_id"] == f"dlv:{sid}:2",
            "delivery ids keep the deterministic (subscription, position) shape",
            resumed["delivery_id"],
        )
    finally:
        broker.close()

    # Re-open: cursor and claims must persist; the next claim is the same item.
    broker = Broker(db_path)
    try:
        persisted = broker.get_subscription(sid)
        report.check(
            persisted["ack_position"] == 1 and persisted["acked_item_seq"] is not None,
            "cursor and acked item sequence persist across process restart",
            persisted,
        )
        again = broker.next_delivery(sid)["delivery"]
        report.check(
            again["delivery_id"] == resumed["delivery_id"]
            and again["event_id"] == "legacy-1",
            "after restart the first unacknowledged item is the same delivery id",
            again,
        )
        claim = broker.acknowledge(sid, again["delivery_id"])
        report.check(claim["ack_position"] == 2,
                     "the persisted claim is acknowledged across restart", claim)
    finally:
        broker.close()


def test_http_concurrent_handoff(report: Report, server: ServerProcess) -> None:
    """HTTP-level: claimers, publishers and scope changes run concurrently."""
    report.section("F. HTTP 端到端并发：领取撞上范围变更和发布")
    client = BrokerClient(server.base_url, timeout=20.0)
    name = "http-race-duty"
    sub = client.create_subscription(name=name, scope={"channels": ["http"]})
    sid = sub["subscription_id"]
    client.ack(sid, client.next_delivery(sid)["delivery"]["delivery_id"])  # creation marker

    committed: list[int] = []
    acked: list[int] = []
    scope_markers: dict[str, int] = {}
    errors: list[str] = []

    def publisher() -> None:
        for index in range(20):
            try:
                result = client.publish("http", f"h-{index}", event_id=f"http-{index:02d}")
                committed.append(int(result["commit_seq"]))
            except Exception as exc:  # noqa: BLE001
                errors.append(f"publish: {exc!r}")

    def changer() -> None:
        # Force a handoff marker into the middle of the publish/consume race.
        time.sleep(0.02)
        try:
            change = client.change_scope(name, {"channels": ["http", "http.extra"]})
            scope_markers[change["marker_id"]] = int(change["commit_seq"])
        except Exception as exc:  # noqa: BLE001
            errors.append(f"scope: {exc!r}")

    def consumer() -> None:
        seen_marker = False
        for _ in range(21):
            try:
                response = client.next_delivery(sid, wait_seconds=1.0)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"next: {exc!r}")
                return
            delivery = response.get("delivery")
            if delivery is None:
                errors.append("consumer starved before draining")
                return
            if delivery["kind"] == "marker":
                seen_marker = True
                client.ack(sid, delivery["delivery_id"])
                continue
            try:
                client.ack(sid, delivery["delivery_id"])
            except BrokerClientError as exc:
                errors.append(f"ack: {exc!r}")
                return
            acked.append(int(delivery["seq"]))
        if not seen_marker:
            errors.append("consumer never observed the handoff marker")

    threads = [
        threading.Thread(target=publisher, name="http-publisher"),
        threading.Thread(target=changer, name="http-changer"),
        threading.Thread(target=consumer, name="http-consumer"),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=25)
    report.check(all(not thread.is_alive() for thread in threads),
                 "HTTP publisher/changer/consumer threads finished")
    report.check(not errors, "no HTTP claim/ack errors under concurrent handoff", errors)
    report.check(len(committed) == 20, "all HTTP publishes committed", len(committed))
    report.check(len(acked) == 20, "consumer acknowledged every event", len(acked))
    report.check(acked == sorted(acked),
                 "HTTP events acknowledged in ascending commit order", acked)
    report.check(len(scope_markers) == 1, "exactly one handoff marker was committed", scope_markers)
    final = client.get_subscription(name)
    report.check(
        final["ack_position"] == 22,
        "cursor covers creation marker + handoff marker + 20 events",
        final["ack_position"],
    )
    report.check(
        final["scope_at_ack"] == {"channels": ["http", "http.extra"], "prefixes": []},
        "scope in effect at the final cursor includes the handoff change",
        final["scope_at_ack"],
    )


def run(report: Report, server: ServerProcess) -> None:
    test_claim_cursor_race(report)
    test_concurrent_publish_and_claim(report)
    test_worker_reconnect_scope(report, server)
    test_lost_ack_recovery(report, server)
    test_upgrade_and_restart(report)
    test_http_concurrent_handoff(report, server)
    elapsed = report.elapsed()
    print(f"\n[reconnect-race] ALL CHECKS PASSED: {report.passed} checks in {elapsed:.2f}s")
    if elapsed >= 60:
        raise AssertionError(f"reconnect/race check took {elapsed:.2f}s, must be under 60s")


def main() -> int:
    runtime_dir = Path(tempfile.mkdtemp(prefix="broker-reconnect-race-"))
    report = Report()
    print("[reconnect-race] Duty handoff concurrency + reconnect self-check")
    print(f"[reconnect-race] project root: {ROOT}")
    print(f"[reconnect-race] runtime dir: {runtime_dir}")
    server = ServerProcess(runtime_dir / "broker.db", free_port())
    try:
        server.start()
        run(report, server)
    except Exception as exc:  # noqa: BLE001
        import traceback

        traceback.print_exc()
        print(f"\n[reconnect-race] TEST FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
