"""Command-line interface for running and exercising the broker."""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from .api import serve
from .broker import Broker
from .client import BrokerClient, BrokerClientError
from .worker import DutyWorker


def _split_csv(values: list[str] | None) -> list[str]:
    result: list[str] = []
    for value in values or []:
        for item in value.split(","):
            item = item.strip()
            if item:
                result.append(item)
    return result


def _read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with Path(path).open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(record, dict):
                raise ValueError(f"{path}:{line_number}: JSON line must be an object")
            records.append(record)
    return records


def publish_jsonl(
    client: BrokerClient, path: str | Path, concurrency: int = 1
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    records = _read_jsonl(path)
    successes: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    def publish_one(record: dict[str, Any]) -> dict[str, Any]:
        channel = record.get("channel")
        if not channel:
            raise ValueError("simulated event requires a non-empty 'channel'")
        body = record.get("body", record.get("message", record.get("payload", "")))
        return client.publish(
            str(channel),
            body,
            event_type=str(record.get("event_type", "simulated.event")),
            headers=record.get("headers") if isinstance(record.get("headers"), dict) else None,
            event_id=record.get("event_id") if isinstance(record.get("event_id"), str) else None,
            source=str(record.get("source", "simulated-data")),
        )

    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        futures = {pool.submit(publish_one, record): record for record in records}
        for future in as_completed(futures):
            record = futures[future]
            try:
                result = future.result()
            except Exception as exc:  # noqa: BLE001 - report all failures
                failures.append({"record": record, "error": str(exc)})
                print(
                    f"[publish] FAILED event_id={record.get('event_id')} "
                    f"channel={record.get('channel')} error={exc}",
                    file=sys.stderr,
                    flush=True,
                )
            else:
                successes.append(result)
                print(
                    f"[publish] OK seq={result['commit_seq']} "
                    f"event_id={result['event_id']} channel={result['channel']} "
                    f"matched={result['matched_subscription_count']} "
                    f"write_bytes={result['logical_write_bytes']}",
                    flush=True,
                )

    successes.sort(key=lambda item: item["commit_seq"])
    print(
        f"[publish] file={path} total={len(records)} ok={len(successes)} "
        f"failed={len(failures)} seq_range="
        f"{successes[0]['commit_seq'] if successes else '-'}.."
        f"{successes[-1]['commit_seq'] if successes else '-'}",
        flush=True,
    )
    return successes, failures


def cmd_serve(args: argparse.Namespace) -> int:
    broker = Broker(args.db)
    try:
        serve(broker, host=args.host, port=args.port)
    finally:
        # serve() closes the broker on normal shutdown; this is a safety net.
        try:
            broker.close()
        except Exception:
            pass
    return 0


def cmd_health(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    print(json.dumps(client.health(), ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_publish_file(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    _, failures = publish_jsonl(client, args.file, concurrency=args.concurrency)
    return 1 if failures else 0


def cmd_worker(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    channels = _split_csv(args.channels)
    prefixes = _split_csv(args.prefixes)
    scope: dict[str, Any] = {"channels": channels or [args.name], "prefixes": prefixes}
    worker = DutyWorker(
        client,
        name=args.name,
        scope=scope,
        poll_wait_seconds=args.poll_wait,
        max_items=args.max_items,
    )
    worker.run_forever(reconnect_delay=args.reconnect_delay)
    return 0


def cmd_cleanup(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    if args.round_id is None and args.create_round:
        round_info = client.create_cleanup_round()
        args.round_id = round_info["round_id"]
        print(
            f"[cleanup] created round={args.round_id} "
            f"targets={round_info['target_count']} "
            f"target_bytes={round_info['target_bytes']} "
            f"write_bytes={round_info['logical_write_bytes']}",
            file=sys.stderr,
            flush=True,
        )
    result = client.cleanup(
        dry_run=args.dry_run,
        batch_size=args.batch_size,
        max_batches=args.max_batches,
        batch_delay_seconds=args.batch_delay,
        round_id=args.round_id,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_cleanup_round(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    if args.round_id is None:
        result = client.list_cleanup_rounds()
        print(json.dumps({"rounds": result}, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        result = client.get_cleanup_round(args.round_id)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_commit_log(args: argparse.Namespace) -> int:
    client = BrokerClient(args.url, timeout=args.timeout)
    commits = client.commit_log(limit=args.limit, after_seq=args.after_seq)
    print(json.dumps(commits, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m broker.cli",
        description="Local Python/SQLite message broker",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve_parser = subparsers.add_parser("serve", help="start the HTTP broker")
    serve_parser.add_argument("--db", default="data/broker.db", help="SQLite database path")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=18080)
    serve_parser.set_defaults(func=cmd_serve)

    health_parser = subparsers.add_parser("health", help="check broker health")
    health_parser.add_argument("--url", default="http://127.0.0.1:18080")
    health_parser.add_argument("--timeout", type=float, default=5.0)
    health_parser.set_defaults(func=cmd_health)

    publish_parser = subparsers.add_parser("publish-file", help="publish JSONL simulated data")
    publish_parser.add_argument("--url", default="http://127.0.0.1:18080")
    publish_parser.add_argument("--file", required=True, help="JSONL file with event records")
    publish_parser.add_argument("--concurrency", type=int, default=1, help="concurrent publishers")
    publish_parser.add_argument("--timeout", type=float, default=30.0)
    publish_parser.set_defaults(func=cmd_publish_file)

    worker_parser = subparsers.add_parser("worker", help="run a duty-program subscriber")
    worker_parser.add_argument("--url", default="http://127.0.0.1:18080")
    worker_parser.add_argument("--name", required=True, help="stable subscription/duty name")
    worker_parser.add_argument(
        "--channels", action="append", default=[], help="channels; repeat or comma-separate"
    )
    worker_parser.add_argument(
        "--prefixes", action="append", default=[], help="channel prefixes; repeat or comma-separate"
    )
    worker_parser.add_argument("--poll-wait", type=float, default=1.0, help="long-poll seconds")
    worker_parser.add_argument("--max-items", type=int, default=None, help="exit after N items")
    worker_parser.add_argument("--reconnect-delay", type=float, default=0.5)
    worker_parser.add_argument("--timeout", type=float, default=30.0)
    worker_parser.set_defaults(func=cmd_worker)

    cleanup_parser = subparsers.add_parser("cleanup", help="delete unreferenced event bodies by round")
    cleanup_parser.add_argument("--url", default="http://127.0.0.1:18080")
    cleanup_parser.add_argument("--dry-run", action="store_true")
    cleanup_parser.add_argument("--batch-size", type=int, default=200)
    cleanup_parser.add_argument("--max-batches", type=int, default=0, help="0 = all batches")
    cleanup_parser.add_argument("--batch-delay", type=float, default=0.0)
    cleanup_parser.add_argument(
        "--round-id",
        default=None,
        help="continue an existing cleanup round; default creates a fresh round",
    )
    cleanup_parser.add_argument(
        "--create-round",
        action="store_true",
        help="create a round first, then continue it (prints the round id)",
    )
    cleanup_parser.add_argument("--timeout", type=float, default=60.0)
    cleanup_parser.set_defaults(func=cmd_cleanup)

    round_parser = subparsers.add_parser(
        "cleanup-round", help="show cleanup round progress (no round id lists all)"
    )
    round_parser.add_argument("--url", default="http://127.0.0.1:18080")
    round_parser.add_argument("--round-id", default=None)
    round_parser.add_argument("--timeout", type=float, default=30.0)
    round_parser.set_defaults(func=cmd_cleanup_round)

    log_parser = subparsers.add_parser("commit-log", help="show durable commit sequence")
    log_parser.add_argument("--url", default="http://127.0.0.1:18080")
    log_parser.add_argument("--limit", type=int, default=200)
    log_parser.add_argument("--after-seq", type=int, default=None)
    log_parser.add_argument("--timeout", type=float, default=10.0)
    log_parser.set_defaults(func=cmd_commit_log)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except BrokerClientError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
