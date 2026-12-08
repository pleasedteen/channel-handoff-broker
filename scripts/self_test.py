#!/usr/bin/env python3
"""End-to-end self-test for the local Python/SQLite message broker.

Run from the project root:

    python3 scripts/self_test.py

The script starts two real HTTP broker subprocesses on ephemeral local ports,
exercises concurrent simulated publishing, strict ack/order semantics, scope
handoff markers, process restart recovery, round-based body cleanup (frozen
targets, overlapping rounds, stop/restart resumption, concurrent publish/ack),
and the subscription-independent publish and candidate-body-independent
round-start write-byte bounds.  It uses only the Python standard library.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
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


def drain_inproc(broker: Broker, sub_id: str, max_items: int = 2000) -> list[dict[str, Any]]:
    """Drain a subscription directly against an in-process broker."""
    items: list[dict[str, Any]] = []
    for _ in range(max_items):
        response = broker.next_delivery(sub_id, wait_seconds=0.0)
        delivery = response.get("delivery")
        if delivery is None:
            return items
        broker.acknowledge(sub_id, delivery["delivery_id"])
        items.append(delivery)
    raise RuntimeError(f"subscription {sub_id} exceeded max_items={max_items}")


def count_db_in(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> int:
    conn = sqlite3.connect(str(db_path), timeout=10)
    try:
        return int(conn.execute(sql, params).fetchone()[0])
    finally:
        conn.close()


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    records = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line and not line.startswith("#"):
                records.append(json.loads(line))
    return records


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
        resumed["delivery_id"] == f"dlv:{order_id}:2"
        and resumed["seq"] == old_event["commit_seq"]
        and resumed["body"] == "OLD_ORDER_BODY",
        "after reconnect/restart delivery resumes at first unacknowledged item",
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
    report.section("4. 按轮清理：目标冻结、两轮重叠、停机恢复、并发发布确认、启动写入上界")

    def count_db(sql: str, params: tuple[Any, ...] = ()) -> int:
        conn = sqlite3.connect(str(clean_server.db_path), timeout=10)
        try:
            return int(conn.execute(sql, params).fetchone()[0])
        finally:
            conn.close()

    # ---- 4a. round start freezes the target set; three-way counts ----------
    round_db = runtime_dir / "rounds.db"
    round_broker = Broker(str(round_db))
    try:
        round_broker.create_subscription(name="r-done", scope={"channels": ["recycle"]})
        round_broker.create_subscription(name="r-offline", scope={"channels": ["offline"]})
        fixed_recycle_body = "R" * 256
        for index in range(8):
            round_broker.publish_event("recycle", fixed_recycle_body, event_id=f"recycle-{index:02d}")
        offline_bodies = ["OFFLINE-" + ("O" * 64) for _ in range(3)]
        for index, body in enumerate(offline_bodies):
            round_broker.publish_event("offline", body, event_id=f"offline-{index:02d}")
        # drain the recycle subscription so those bodies become reclaimable
        done = round_broker.get_subscription_by_name("r-done")
        drain_inproc(round_broker, done["subscription_id"])

        created = round_broker.create_cleanup_round()
        round_id = created["round_id"]
        report.check(
            created["target_count"] == 8
            and created["target_bytes"] == 8 * len(fixed_recycle_body.encode("utf-8"))
            and created["pending_count"] == 8
            and created["round_deleted_count"] == 0
            and created["other_round_deleted_count"] == 0,
            "round freezes 8 reclaimable targets with byte totals; offline bodies excluded",
            created,
        )

        # An event published after the round started is outside the fixed scope.
        late = round_broker.publish_event("recycle", "AFTER_ROUND_START", event_id="recycle-late")
        progress_after_late = round_broker.get_cleanup_round(round_id)
        report.check(
            progress_after_late["target_count"] == 8
            and progress_after_late["pending_count"] == 8,
            "events committed after round start never join the frozen target set",
            progress_after_late,
        )

        first_batch = round_broker.run_cleanup_round(round_id=round_id, batch_size=3, max_batches=1)
        report.check(
            first_batch["status"] == "active"
            and first_batch["round_deleted_count"] == 3
            and first_batch["round_deleted_bytes"] == 3 * 256
            and first_batch["pending_count"] == 5
            and first_batch["pending_bytes"] == 5 * 256
            and first_batch["other_round_deleted_count"] == 0
            and first_batch["batches_this_call"] == 1,
            "first batch reports this-round deletes and remaining pending counts/bytes",
            first_batch,
        )
        report.check(
            first_batch["partition_consistent"]
            and first_batch["round_deleted_count"]
            + first_batch["other_round_deleted_count"]
            + first_batch["pending_count"] == first_batch["target_count"],
            "deleted + other-round + pending partition the fixed target set",
        )

        # ---- 4b. two overlapping rounds: bodies another round removed first ----
        second = round_broker.create_cleanup_round()
        second_id = second["round_id"]
        report.check(
            second["target_count"] == 5,
            "a later round only sees the five bodies still stored (three already removed)",
            second,
        )
        second_done = round_broker.run_cleanup_round(round_id=second_id, batch_size=10)
        report.check(
            second_done["status"] == "completed"
            and second_done["round_deleted_count"] == 5
            and second_done["other_round_deleted_count"] == 0,
            "second round deletes the five bodies still present at its start",
            second_done,
        )

        first_resumed = round_broker.run_cleanup_round(round_id=round_id, batch_size=10)
        report.check(
            first_resumed["status"] == "completed"
            and first_resumed["round_deleted_count"] == 3
            and first_resumed["round_deleted_bytes"] == 3 * 256
            and first_resumed["other_round_deleted_count"] == 5
            and first_resumed["other_round_deleted_bytes"] == 5 * 256
            and first_resumed["pending_count"] == 0,
            "resumed first round counts the other five as deleted-by-other-round, never re-deletes",
            first_resumed,
        )
        report.check(
            first_resumed["partition_consistent"],
            "overlapping round final counts still partition consistently",
            first_resumed,
        )
        report.check(
            round_broker.stats()["cleanup_deleted_bodies"] == 8,
            "actual physical deletions are 8, not the sum across overlapping rounds",
            round_broker.stats(),
        )

        # Offline bodies and event metadata survive; only bodies are nulled.
        report.check(
            count_db_in(round_db, "SELECT COUNT(*) FROM events WHERE channel='offline' AND body_deleted=1") == 0,
            "offline-needed bodies are retained across both rounds",
        )
        report.check(
            count_db_in(round_db, "SELECT COUNT(*) FROM events") == 12
            and count_db_in(round_db, "SELECT COUNT(*) FROM events WHERE body_deleted=1") == 8,
            "event rows and metadata remain; only reclaimable bodies are removed",
        )
        late_stored = round_broker.store.read_conn().execute(
            "SELECT body_deleted FROM events WHERE event_id = 'recycle-late'"
        ).fetchone()[0]
        report.check(late_stored == 0, "post-round-start event body is untouched", late_stored)

        # ---- 4c. round-start write bound is independent of candidate count ----
        def round_start_write_bytes(candidate_count: int, body_size: int) -> tuple[int, int, dict[str, Any]]:
            probe_db = runtime_dir / f"round-bound-{candidate_count}-{body_size}.db"
            probe = Broker(str(probe_db))
            try:
                probe.create_subscription(name="b-sub", scope={"channels": ["keep"]})
                probe.publish_event("keep", "K", event_id="keep-1")
                for index in range(candidate_count):
                    probe.publish_event(
                        "recycle", "Z" * body_size, event_id=f"bc-{index:04d}"
                    )
                info = probe.create_cleanup_round()
                return (
                    int(info["logical_write_bytes"]),
                    int(info["target_count"]),
                    info["write_accounting"]["field_bytes_breakdown"],
                )
            finally:
                probe.close()

        round_start_bytes: dict[int, int] = {}
        for candidate_count in (1, 64, 256):
            write_bytes, target_count, breakdown = round_start_write_bytes(candidate_count, 128)
            round_start_bytes[candidate_count] = write_bytes
            report.check(
                target_count == candidate_count,
                f"bound setup: round sees {candidate_count} frozen candidates",
                target_count,
            )
            report.check(
                all(not key.startswith("events.") for key in breakdown),
                f"round start never writes event body fields at N={candidate_count}",
                sorted(breakdown),
            )
        print(f"    round-start logical_write_bytes by candidate count: {round_start_bytes}")
        # The per-target cost is a fixed integer pair (seq + body_size),
        # independent of how large each body is.  Hence total round-start bytes
        # grow linearly in the number of targets with a small, body-size-
        # independent per-target slope (no body bytes are ever copied).
        per_target_64 = (round_start_bytes[64] - round_start_bytes[1]) / 63
        per_target_256 = (round_start_bytes[256] - round_start_bytes[64]) / 192
        print(f"    marginal round-start bytes/target: {per_target_64:.3f}, {per_target_256:.3f}")
        report.check(
            per_target_64 <= 8 and per_target_256 <= 8,
            "round-start per-candidate cost is a small constant independent of body size",
            {"slope_1_64": per_target_64, "slope_64_256": per_target_256},
        )
        # Doubling every body 32x while keeping the target count fixed must not
        # change round-start write bytes (no body payload is written).
        fixed_n: dict[int, int] = {}
        for body_size in (128, 4096):
            fixed_n[body_size], fixed_targets, _ = round_start_write_bytes(32, body_size)
            report.check(fixed_targets == 32, "fixed-N probe freezes 32 targets", fixed_targets)
        print(f"    fixed 32 targets, body 128B vs 4096B round-start bytes: {fixed_n}")
        report.check(
            fixed_n[128] == fixed_n[4096],
            "with the same target count, round-start write bytes are identical for 128B and 4096B bodies",
            fixed_n,
        )
    finally:
        round_broker.close()

    # ---- 4d. batch commit -> stop -> restart resumes the same round --------
    clean_client = BrokerClient(clean_server.base_url, timeout=20.0)
    clean_client.create_subscription(name="clean-done", scope={"channels": ["recycle"]})
    for index in range(8):
        clean_client.publish("recycle", fixed_recycle_body, event_id=f"http-recycle-{index:02d}")
    http_done = clean_client.get_subscription_by_name("clean-done")
    drain_subscription(clean_client, http_done["subscription_id"])
    offline_sub = clean_client.create_subscription(name="clean-offline", scope={"channels": ["offline"]})
    offline_id = offline_sub["subscription_id"]
    http_offline_bodies = [f"OFFLINE-{index}-" + ("O" * 64) for index in range(3)]
    for index, body in enumerate(http_offline_bodies):
        clean_client.publish("offline", body, event_id=f"http-offline-{index:02d}")

    http_round = clean_client.create_cleanup_round()
    http_round_id = http_round["round_id"]
    report.check(
        http_round["target_count"] == 8 and http_round["pending_count"] == 8,
        "HTTP round freezes the eight drained recycle bodies",
        http_round,
    )
    stopped_batch = clean_client.run_cleanup_round(http_round_id, batch_size=3, max_batches=1)
    report.check(
        stopped_batch["round_deleted_count"] == 3 and stopped_batch["status"] == "active",
        "one batch commits then the round remains active for a stop/restart",
        stopped_batch,
    )

    clean_server.restart()
    restarted_client = BrokerClient(clean_server.base_url, timeout=20.0)
    resumed_progress = restarted_client.get_cleanup_round(http_round_id)
    report.check(
        resumed_progress["status"] == "active"
        and resumed_progress["round_deleted_count"] == 3
        and resumed_progress["pending_count"] == 5
        and resumed_progress["target_count"] == 8,
        "after broker restart the same round and its cursor are still queryable",
        resumed_progress,
    )
    resumed = restarted_client.run_cleanup_round(http_round_id, batch_size=3)
    report.check(
        resumed["status"] == "completed"
        and resumed["round_deleted_count"] == 8
        and resumed["round_deleted_bytes"] == 8 * 256
        and resumed["other_round_deleted_count"] == 0
        and resumed["pending_count"] == 0
        and resumed["batches"] == 3,
        "restart resumes the original round and committed deletes are not re-counted",
        resumed,
    )
    # Continuing a completed round is idempotent and adds no deletions.
    again = restarted_client.run_cleanup_round(http_round_id, batch_size=3)
    report.check(
        again["status"] == "completed" and again["round_deleted_count"] == 8 and again["pending_count"] == 0,
        "re-running a completed round changes nothing",
        again,
    )
    report.check(
        count_db("SELECT COUNT(*) FROM events WHERE channel='offline' AND body_deleted=1") == 0,
        "restarted cleanup still retains every offline-needed body",
    )

    # ---- 4e. independent publish/ack while batch cleanup runs ---------------
    background_result: dict[str, Any] = {}

    def background_cleanup() -> None:
        try:
            bg_round = restarted_client.create_cleanup_round()
            background_result["report"] = restarted_client.run_cleanup_round(
                bg_round["round_id"], batch_size=1, max_batches=100, batch_delay_seconds=0.1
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
        "an independent client can publish and strictly acknowledge while cleanup batches commit",
        {"publish_seq": independent_pub["commit_seq"], "ack": independent_ack},
    )

    cleanup_thread.join(timeout=20)
    report.check(not cleanup_thread.is_alive(), "background round-based cleanup finished")
    report.check("error" not in background_result, "background cleanup did not fail", background_result)

    final_report = restarted_client.cleanup_report()
    print(f"    resumed round: {json.dumps(resumed, ensure_ascii=False, sort_keys=True)}")
    print(f"    final report:  {json.dumps(final_report, ensure_ascii=False, sort_keys=True)}")
    report.check(final_report["retained_needed_bodies"] >= 3,
                 "final report still retains every offline-needed body", final_report)

    offline_marker = restarted_client.next_delivery(offline_id, wait_seconds=0.0)["delivery"]
    report.check(offline_marker["kind"] == "marker", "offline subscriber first receives its marker")
    restarted_client.ack(offline_id, offline_marker["delivery_id"])
    offline_first = restarted_client.next_delivery(offline_id, wait_seconds=0.0)["delivery"]
    report.check(
        offline_first["event_id"] == "http-offline-00" and offline_first["body"] == http_offline_bodies[0],
        "offline subscription can still read a retained body after rounds and restart",
        offline_first,
    )
    restarted_client.ack(offline_id, offline_first["delivery_id"])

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
