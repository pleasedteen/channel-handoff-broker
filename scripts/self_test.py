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
    report.section("6. 主备租约：续期、失联接班、迟到确认拒绝")
    lease_client = BrokerClient(main_server.base_url, timeout=20.0)
    lease_sub = lease_client.create_subscription(
        name="lease-duty", scope={"channels": ["lease"] }, lease_enabled=True
    )
    lease_id = lease_sub["subscription_id"]
    report.check(
        lease_sub["lease_enabled"] is True and lease_sub["lease_generation"] == 0,
        "lease subscription created in primary/standby mode",
        lease_sub,
    )

    # Before anyone claims the lease, neither candidate may claim/ack.
    lease_client.publish("lease", "LEASE_OLD_BODY", event_id="lease-e1")
    scope_before_takeover = lease_client.change_scope(
        lease_id, {"channels": ["lease", "standby"]}
    )
    lease_client.publish("standby", "LEASE_AFTER_MARKER_BODY", event_id="lease-e2")
    unowned = lease_client.lease_status(lease_id)
    report.check(
        unowned["lease_enabled"] and unowned["lease_holder"] is None,
        "lease starts unowned until a worker claims it",
        unowned,
    )
    try:
        lease_client.next_delivery(lease_id)
        report.check(False, "next without a lease is rejected")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "lease_required",
            "claiming without the current lease is rejected",
            exc.payload,
        )

    primary = lease_client.acquire_lease(lease_id, holder="worker-primary", lease_ms=400)
    report.check(
        primary["lease_acquired"] and primary["lease_generation"] == 1,
        "primary worker acquires the first lease generation",
        primary,
    )
    renewed = lease_client.acquire_lease(lease_id, holder="worker-primary", lease_ms=400)
    report.check(
        not renewed["lease_acquired"]
        and renewed["lease_token"] == primary["lease_token"]
        and renewed["lease_generation"] == primary["lease_generation"],
        "an incumbent renewal keeps the same token/generation (slow item keeps its lease)",
        {"primary": primary, "renewed": renewed},
    )
    try:
        lease_client.acquire_lease(lease_id, holder="worker-standby", lease_ms=400)
        report.check(False, "standby cannot steal a live lease")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "lease_not_available",
            "standby is refused while the incumbent lease is live",
            exc.payload,
        )

    # The primary claims the backlog, renews twice while "processing", then
    # disappears without acking: the item stays first-unacknowledged.
    first_item = lease_client.next_delivery(
        lease_id,
        lease_token=primary["lease_token"],
        lease_generation=primary["lease_generation"],
    )["delivery"]
    report.check(
        first_item["kind"] == "marker" and first_item["position"] == 1,
        "primary claims the creation marker first",
        first_item,
    )
    for _ in range(2):
        lease_client.acquire_lease(lease_id, holder="worker-primary", lease_ms=400)
    report.check(
        lease_client.lease_status(lease_id)["lease_holder"] == "worker-primary",
        "continued renewals keep the incumbent eligible during a long item",
    )
    time.sleep(0.45)  # incumbent stops renewing; eligibility lapses

    standby = lease_client.acquire_lease(lease_id, holder="worker-standby", lease_ms=400)
    report.check(
        standby["lease_acquired"]
        and standby["lease_generation"] == primary["lease_generation"] + 1
        and standby["lease_token"] != primary["lease_token"],
        "standby takes over after the incumbent is unreachable and eligibility expires",
        {"primary": primary, "standby": standby},
    )
    resumed = lease_client.next_delivery(
        lease_id,
        lease_token=standby["lease_token"],
        lease_generation=standby["lease_generation"],
    )["delivery"]
    report.check(
        resumed["delivery_id"] == first_item["delivery_id"]
        and resumed["kind"] == "marker",
        "standby resumes from the first unacknowledged item rather than skipping it",
        resumed,
    )

    old_token = primary["lease_token"]
    old_generation = primary["lease_generation"]
    try:
        lease_client.next_delivery(
            lease_id, lease_token=old_token, lease_generation=old_generation
        )
        report.check(False, "late next with the old lease is rejected")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "stale_lease",
            "a late claim from the previous tenure cannot get an item",
            exc.payload,
        )
    try:
        lease_client.ack(
            lease_id,
            first_item["delivery_id"],
            lease_token=old_token,
            lease_generation=old_generation,
        )
        report.check(False, "late ack with the old lease is rejected")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "stale_lease",
            "a late ack reusing the same delivery_id cannot advance the cursor",
            exc.payload,
        )

    standby_ack = lease_client.ack(
        lease_id,
        resumed["delivery_id"],
        lease_token=standby["lease_token"],
        lease_generation=standby["lease_generation"],
    )
    report.check(
        standby_ack["acknowledged"] and standby_ack["ack_position"] == 1,
        "the current lease holder can acknowledge and advance the cursor",
        standby_ack,
    )

    backlog_order = []
    while True:
        response = lease_client.next_delivery(
            lease_id,
            lease_token=standby["lease_token"],
            lease_generation=standby["lease_generation"],
        )
        delivery = response.get("delivery")
        if delivery is None:
            break
        ack = lease_client.ack(
            lease_id,
            delivery["delivery_id"],
            lease_token=standby["lease_token"],
            lease_generation=standby["lease_generation"],
        )
        if not ack.get("acknowledged"):
            raise RuntimeError(f"standby ack failed: {ack}")
        backlog_order.append(
            (delivery["kind"], delivery.get("event_id") or delivery.get("marker_id"))
        )
    report.check(
        [item[0] for item in backlog_order] == ["event", "marker", "event"]
        and backlog_order[0][1] == "lease-e1"
        and backlog_order[1][1] == scope_before_takeover["marker_id"]
        and backlog_order[2][1] == "lease-e2",
        "standby processes backlog and handoff marker in original commit order",
        backlog_order,
    )

    # Lease state must survive a broker restart: the incumbent token/generation
    # keep working, and an old tenure stays stale across the restart.
    main_server.restart()
    restarted_lease = BrokerClient(main_server.base_url, timeout=10.0)
    status_after_restart = restarted_lease.lease_status(lease_id)
    report.check(
        status_after_restart["lease_generation"] == standby["lease_generation"]
        and status_after_restart["lease_holder"] == "worker-standby",
        "lease tenure survives broker restart",
        status_after_restart,
    )
    try:
        restarted_lease.ack(
            lease_id,
            first_item["delivery_id"],
            lease_token=old_token,
            lease_generation=old_generation,
        )
        report.check(False, "old-tenure ack is rejected after restart")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409
            and exc.payload["error"]["code"] in ("stale_lease", "ack_not_current"),
            "a late ack from before the restart cannot advance the cursor",
            exc.payload,
        )
    post_restart_pub = restarted_lease.publish(
        "standby", "LEASE_POST_RESTART_BODY", event_id="lease-e3"
    )
    try:
        restarted_lease.next_delivery(
            lease_id, lease_token=old_token, lease_generation=old_generation
        )
        report.check(False, "post-restart late next is rejected")
    except BrokerClientError as exc:
        report.check(
            exc.status == 409 and exc.payload["error"]["code"] == "stale_lease",
            "post-restart late claim still cannot read a delivery",
            exc.payload,
        )
    tail = restarted_lease.next_delivery(
        lease_id,
        lease_token=standby["lease_token"],
        lease_generation=standby["lease_generation"],
    )["delivery"]
    report.check(
        tail["event_id"] == "lease-e3" and tail["body"] == "LEASE_POST_RESTART_BODY",
        "current tenure reads the post-restart event",
        tail,
    )
    restarted_lease.ack(
        lease_id,
        tail["delivery_id"],
        lease_token=standby["lease_token"],
        lease_generation=standby["lease_generation"],
    )

    # ------------------------------------------------------------------ 6b
    report.section("6b. 未开启主备的订阅沿用原有领取/逐项确认/旧确认重试")
    plain = restarted_lease.create_subscription(
        name="plain-duty", scope={"channels": ["plain"]}, lease_enabled=False
    )
    plain_id = plain["subscription_id"]
    report.check(
        plain["lease_enabled"] is False, "plain subscription is not in lease mode"
    )
    restarted_lease.publish("plain", "PLAIN_BODY", event_id="plain-e1")
    plain_marker = restarted_lease.next_delivery(plain_id)["delivery"]
    duplicate = restarted_lease.ack(
        plain_id, plain_marker["delivery_id"]
    )
    report.check(
        duplicate["acknowledged"] and not duplicate["duplicate"]
        and duplicate["ack_position"] == 1,
        "plain subscription claims and strictly acknowledges with no lease token",
        duplicate,
    )
    try:
        plain_again = restarted_lease.ack(plain_id, plain_marker["delivery_id"])
    except BrokerClientError as exc:
        raise AssertionError(f"plain duplicate ack should be accepted: {exc.payload}")
    report.check(
        plain_again.get("duplicate") is True,
        "plain subscription keeps the original duplicate-ack retry behavior",
        plain_again,
    )
    plain_event = restarted_lease.next_delivery(plain_id)["delivery"]
    report.check(
        plain_event["event_id"] == "plain-e1",
        "plain subscription claims the next item after ack",
        plain_event,
    )
    restarted_lease.ack(plain_id, plain_event["delivery_id"])
    try:
        restarted_lease.next_delivery(plain_id, lease_token="bogus", lease_generation=99)
        report.check(
            True, "an unused lease token is ignored for a plain subscription"
        )
    except BrokerClientError as exc:
        report.check(
            False, "lease parameters must not affect plain subscriptions", exc.payload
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
