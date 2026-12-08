#!/usr/bin/env python3
"""Local concurrency self-check for empty-queue long polling.

Run from the project root:

    python3 scripts/concurrency_check.py

It starts one real broker subprocess and drives it over HTTP:

1. creates 128 empty subscriptions and parks one long-poll on each;
2. reports how many requests are concurrently waiting and how much the
   broker process thread count grew compared with its idle baseline;
3. measures database read connections during a quiet wait window (no
   repeated queries while the queue is quiet);
4. publishes an unrelated event and verifies the waiters neither wake early
   nor cause per-subscription queries;
5. publishes one matching event per subscription and measures the wakeup
   latency (must be under one second), plus a scope-handoff marker wakeup;
6. exercises the commit-in-the-gap window between the first empty check and
   the start of waiting.

Everything finishes well inside 80 seconds and requires only the standard
library.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from broker.broker import Broker  # noqa: E402
from broker.client import BrokerClient, BrokerClientError  # noqa: E402

WAITERS = 128
WAIT_SECONDS = 8.0
THREAD_GROWTH_LIMIT = 16
WAKE_DEADLINE = 1.0
MAX_RUNTIME = 80.0

STARTED = time.monotonic()


class CheckFailure(AssertionError):
    pass


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def process_thread_count(pid: int) -> int:
    """Read the thread count of a process from /proc, if available."""
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("Threads:"):
                    return int(line.split(":", 1)[1].strip())
    except (OSError, ValueError):
        pass
    return -1


def server_pid(server: "ServerProcess") -> int:
    assert server.proc is not None
    return int(server.proc.pid)


def report(label: str, **fields: Any) -> None:
    details = " ".join(f"{key}={value}" for key, value in fields.items())
    print(f"  {label}{(' ' + details) if details else ''}", flush=True)


def require(condition: bool, label: str, detail: Any = None) -> None:
    if condition:
        print(f"  [PASS] {label}", flush=True)
        return
    print(f"  [FAIL] {label}", flush=True)
    if detail is not None:
        print(f"         detail: {detail}", flush=True)
    raise CheckFailure(label)


class ServerProcess:
    def __init__(self, db_path: Path, port: int):
        self.db_path = db_path
        self.base_url = f"http://127.0.0.1:{port}"
        self.port = port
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
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self._log_handle.flush()
                raise RuntimeError(
                    f"broker exited early; log:\n"
                    f"{self.log_path.read_text(encoding='utf-8', errors='replace')}"
                )
            try:
                if client.health().get("status") == "ok":
                    return
            except BrokerClientError:
                pass
            time.sleep(0.05)
        raise RuntimeError("broker did not become ready")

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


def prepare_empty_subscriptions(client: BrokerClient, count: int) -> list[str]:
    """Create ``count`` subscriptions and drain their creation markers."""
    sub_ids: list[str] = []
    for index in range(count):
        name = f"empty-duty-{index:03d}"
        sub = client.create_subscription(name=name, scope={"channels": [f"empty-{index:03d}"]})
        sub_id = sub["subscription_id"]
        marker = client.next_delivery(sub_id, wait_seconds=0.0)["delivery"]
        assert marker is not None and marker["kind"] == "marker"
        client.ack(sub_id, marker["delivery_id"])
        sub_ids.append(sub_id)
    return sub_ids


def test_commit_in_the_gap() -> dict[str, Any]:
    """A commit between the first empty read and the wait registration."""
    broker = Broker(str(Path(tempfile.mkdtemp(prefix="broker-gap-")) / "gap.db"))
    try:
        sub = broker.create_subscription("gap-duty", {"channels": ["gap"]})
        sub_id = sub["subscription_id"]
        marker = broker.next_delivery(sub_id, wait_seconds=0.0)["delivery"]
        broker.acknowledge(sub_id, marker["delivery_id"])

        original = broker._check_delivery
        state = {"hooked": False}

        def hooked(target_sub_id: str) -> dict[str, Any]:
            result = original(target_sub_id)
            if result["delivery"] is None and not state["hooked"]:
                # Commit exactly between the empty read and registration.
                state["hooked"] = True
                broker.publish_event("gap", "GAP_BODY", event_id="gap-commit")
            return result

        broker._check_delivery = hooked  # type: ignore[assignment]
        started = time.monotonic()
        result = broker.next_delivery(sub_id, wait_seconds=3.0)
        elapsed = time.monotonic() - started
        return {
            "delivery": result["delivery"],
            "elapsed": elapsed,
        }
    finally:
        broker.close()


def run(server: ServerProcess) -> None:
    client = BrokerClient(server.base_url, timeout=15.0)
    pid = server_pid(server)

    print("\n=== 1. 准备 128 个空订阅 ===", flush=True)
    sub_ids = prepare_empty_subscriptions(client, WAITERS)
    report(
        "prepared empty subscriptions",
        count=len(sub_ids),
        waiting_requests=client.metrics().get("waiting_requests", -1),
    )
    baseline_threads = process_thread_count(pid)
    report("broker idle thread count", threads=baseline_threads)

    print("\n=== 2. 128 个并发空队列长轮询 ===", flush=True)
    waiter_errors: list[str] = []
    done_at: dict[int, float] = {}
    deliveries: dict[int, dict[str, Any]] = {}
    started_at: dict[int, float] = {}
    release = threading.Event()

    def waiter(index: int) -> None:
        started_at[index] = time.monotonic()
        try:
            response = client.next_delivery(sub_ids[index], wait_seconds=WAIT_SECONDS)
            deliveries[index] = response.get("delivery")
            done_at[index] = time.monotonic()
        except Exception as exc:  # noqa: BLE001
            waiter_errors.append(f"{index}: {exc}")
            done_at[index] = time.monotonic()
        finally:
            release.set()

    threads = [
        threading.Thread(target=waiter, args=(index,), name=f"waiter-{index}", daemon=True)
        for index in range(WAITERS)
    ]
    for thread in threads:
        thread.start()

    wait_deadline = time.monotonic() + 10.0
    peak_threads = baseline_threads
    observed_waiting = 0
    while time.monotonic() < wait_deadline:
        health = client.health()
        observed_waiting = int(health.get("waiting_requests", 0))
        sampled = process_thread_count(pid)
        if sampled > peak_threads:
            peak_threads = sampled
        if observed_waiting >= WAITERS:
            break
        time.sleep(0.02)

    require(
        observed_waiting >= WAITERS,
        f"all {WAITERS} requests are concurrently suspended on empty queues",
        {"waiting": observed_waiting},
    )
    thread_growth = peak_threads - baseline_threads
    report(
        "concurrent waiting situation",
        waiting_requests=observed_waiting,
        idle_threads=baseline_threads,
        peak_threads=peak_threads,
        thread_growth=thread_growth,
        thread_growth_limit=THREAD_GROWTH_LIMIT,
    )
    if baseline_threads >= 0:
        require(
            thread_growth <= THREAD_GROWTH_LIMIT,
            f"broker thread growth {thread_growth} <= {THREAD_GROWTH_LIMIT} under "
            f"{WAITERS} suspended waits",
            {"growth": thread_growth, "peak": peak_threads, "idle": baseline_threads},
        )
    else:
        report("thread count unavailable on this platform; skipped /proc assertion")

    print("\n=== 3. 安静等待期间的数据库查询次数 ===", flush=True)
    quiet_before = client.metrics()
    quiet_start = time.monotonic()
    time.sleep(2.0)
    quiet_after = client.metrics()
    quiet_seconds = time.monotonic() - quiet_start
    read_delta = int(quiet_after.get("db_read_connections", 0)) - int(quiet_before.get("db_read_connections", 0))
    # The closing sample is itself one health read; subtract it.
    delivery_reads = max(0, read_delta - 1)
    report(
        "quiet wait window",
        seconds=f"{quiet_seconds:.2f}",
        delivery_db_reads=delivery_reads,
        sampling_reads=read_delta - delivery_reads,
        waiting_requests=quiet_after.get("waiting_requests", 0),
        wakeups=quiet_after.get("stats", {}).get("wait_wakeups", -1),
        timeouts=quiet_after.get("stats", {}).get("wait_timeouts", -1),
    )
    require(
        quiet_after.get("waiting_requests", 0) >= WAITERS,
        "waiters remain suspended for the whole quiet window",
        quiet_after.get("waiting_requests", 0),
    )
    require(
        delivery_reads == 0,
        "no per-subscription database reads while quietly waiting",
        {"delta": read_delta, "delivery_reads": delivery_reads},
    )

    print("\n=== 4. 无关发布不唤醒、也不逐订阅查库 ===", flush=True)
    noise_before = client.metrics()
    noise = client.publish("unrelated-noise", "NOBODY_CARES", event_id="noise-1")
    noise_after = client.metrics()
    noise_reads = int(noise_after.get("db_read_connections", 0)) - int(noise_before.get("db_read_connections", 0))
    time.sleep(0.2)
    still_waiting = client.metrics().get("waiting_requests", 0)
    report(
        "unrelated publish",
        matched_subscriptions=noise["matched_subscription_count"],
        db_reads_for_publish=noise_reads,
        waiting_requests_after=still_waiting,
        wakeups=noise_after.get("stats", {}).get("wait_wakeups", -1),
    )
    require(
        noise["matched_subscription_count"] == 0,
        "unrelated publish matches no empty subscription",
        noise,
    )
    require(
        still_waiting >= WAITERS,
        "unrelated publish does not end any wait early",
        {"waiting_after": still_waiting},
    )
    require(
        noise_reads <= 3,
        "unrelated publish performs O(1) reads, not one per subscription",
        {"db_reads": noise_reads, "subscriptions": WAITERS},
    )

    print("\n=== 5. 匹配事件在 1 秒内返回当前项 ===", flush=True)
    publish_started: dict[int, float] = {}
    publish_results: list[dict[str, Any]] = []

    def publish_for(index: int) -> None:
        publish_started[index] = time.monotonic()
        result = client.publish(
            f"empty-{index:03d}", f"WAKE_BODY_{index:03d}", event_id=f"wake-{index:03d}"
        )
        publish_results.append(result)

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(publish_for, index) for index in range(WAITERS)]
        for future in concurrent.futures.as_completed(futures):
            future.result()

    deadline = time.monotonic() + WAKE_DEADLINE + 3.0
    for thread in threads:
        thread.join(timeout=max(0.01, deadline - time.monotonic()))

    awake = [index for index in range(WAITERS) if deliveries.get(index)]
    latencies = [
        done_at[index] - publish_started[index]
        for index in awake
        if index in publish_started and index in done_at
    ]
    max_latency = max(latencies) if latencies else float("inf")
    median_latency = sorted(latencies)[len(latencies) // 2] if latencies else float("inf")
    report(
        "matching-event wakeup",
        awakened=len(awake),
        total=WAITERS,
        max_latency=f"{max_latency:.3f}s",
        median_latency=f"{median_latency:.3f}s",
    )
    require(not waiter_errors, "no waiter raised an error", waiter_errors[:3])
    require(
        len(awake) == WAITERS,
        "every suspended subscription returned its current matching item",
        {"awakened": len(awake), "total": WAITERS},
    )
    require(
        all(deliveries[index]["event_id"] == f"wake-{index:03d}" for index in awake),
        "each waiter returned the item matching its own channel",
    )
    require(
        max_latency <= WAKE_DEADLINE,
        f"matching commit wakes the subscription within {WAKE_DEADLINE:.0f}s",
        {"max_latency": f"{max_latency:.3f}s"},
    )

    print("\n=== 6. 订阅交接标记在 1 秒内返回当前项 ===", flush=True)
    mark_sub = client.create_subscription(
        name="marker-wake-duty", scope={"channels": ["marker-wake"]}
    )
    mark_id = mark_sub["subscription_id"]
    mark_marker = client.next_delivery(mark_id, wait_seconds=0.0)["delivery"]
    client.ack(mark_id, mark_marker["delivery_id"])

    mark_result: dict[str, Any] = {}

    def wait_for_marker() -> None:
        mark_result["started"] = time.monotonic()
        mark_result["response"] = client.next_delivery(mark_id, wait_seconds=WAIT_SECONDS)
        mark_result["done"] = time.monotonic()

    mark_thread = threading.Thread(target=wait_for_marker, name="marker-waiter", daemon=True)
    mark_thread.start()
    while client.metrics().get("waiting_requests", 0) < 1:
        time.sleep(0.01)
    time.sleep(0.1)
    change_started = time.monotonic()
    scope_change = client.change_scope(mark_id, {"channels": ["marker-wake", "marker-extra"]})
    mark_thread.join(timeout=WAKE_DEADLINE + 3.0)
    marker_latency = mark_result.get("done", time.monotonic()) - change_started
    marker_delivery = (mark_result.get("response") or {}).get("delivery")
    report(
        "scope-handoff wakeup",
        marker_seq=scope_change["commit_seq"],
        latency=f"{marker_latency:.3f}s",
        kind=(marker_delivery or {}).get("kind"),
    )
    require(
        marker_delivery is not None and marker_delivery["kind"] == "marker",
        "scope change wakes the waiter with its handoff marker item",
        marker_delivery,
    )
    require(
        marker_latency <= WAKE_DEADLINE,
        f"handoff marker is returned within {WAKE_DEADLINE:.0f}s",
        {"latency": f"{marker_latency:.3f}s"},
    )

    print("\n=== 7. 首次查空与开始等待之间的提交 ===", flush=True)
    gap = test_commit_in_the_gap()
    report(
        "commit in gap window",
        elapsed=f"{gap['elapsed']:.3f}s",
        kind=(gap["delivery"] or {}).get("kind"),
    )
    require(
        gap["delivery"] is not None and gap["delivery"]["event_id"] == "gap-commit",
        "a commit between the first empty check and registration is not lost",
        gap["delivery"],
    )
    require(
        gap["elapsed"] <= WAKE_DEADLINE,
        f"gap-window commit is returned within {WAKE_DEADLINE:.0f}s",
        {"elapsed": f"{gap['elapsed']:.3f}s"},
    )


def main() -> int:
    runtime_dir = Path(tempfile.mkdtemp(prefix="broker-concurrency-check-"))
    server = ServerProcess(runtime_dir / "concurrency.db", free_port())
    print("[check] Local empty-queue long-poll concurrency self-check")
    print(f"[check] runtime dir: {runtime_dir}")
    try:
        server.start()
        print(f"  [server] ready {server.base_url} log={server.log_path}", flush=True)
        run(server)
    except CheckFailure as exc:
        print(f"\n[check] FAILED: {exc}", file=sys.stderr, flush=True)
        return 1
    except Exception as exc:  # noqa: BLE001
        import traceback

        traceback.print_exc()
        print(f"\n[check] ERROR: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 1
    finally:
        server.stop()
    elapsed = time.monotonic() - STARTED
    print(f"\n[check] ALL CONCURRENCY CHECKS PASSED in {elapsed:.2f}s")
    if elapsed >= MAX_RUNTIME:
        print(f"[check] FAILED: runtime {elapsed:.2f}s exceeds {MAX_RUNTIME:.0f}s", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
