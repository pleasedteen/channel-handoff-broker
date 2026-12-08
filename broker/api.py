"""HTTP JSON interface for the local broker.

The server is built directly on ``asyncio``.  A request handler performs its
JSON work on a small fixed pool of request threads, but an empty-queue
long-poll only performs one quick SQLite check and then awaits a per-
subscription notification.  Suspended waits therefore consume no OS thread:
128 concurrent empty subscriptions add only the bounded request pool, not one
blocked thread per request.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .broker import Broker
from .errors import BrokerError

MAX_REQUEST_BYTES = 64 * 1024 * 1024

# Bounded so that many suspended long-polls cannot grow the thread count.  An
# empty-queue waiter releases its thread after the first check and sleeps on an
# asyncio event, so this pool is only used for short JSON/SQLite work.
REQUEST_THREADS = 8

_STATUS_REASONS = {
    200: "OK",
    201: "Created",
    400: "Bad Request",
    404: "Not Found",
    409: "Conflict",
    413: "Payload Too Large",
    500: "Internal Server Error",
}


class _Request:
    __slots__ = ("method", "path", "query", "body")

    def __init__(self, method: str, path: str, query: dict[str, list[str]], body: bytes):
        self.method = method
        self.path = path
        self.query = query
        self.body = body

    def query_first(self, key: str, default: str | None = None) -> str | None:
        values = self.query.get(key)
        return values[0] if values else default

    def json_body(self) -> dict[str, Any]:
        if not self.body:
            return {}
        if len(self.body) > MAX_REQUEST_BYTES:
            raise BrokerError(
                "request body is too large", status=413, code="payload_too_large"
            )
        try:
            value = json.loads(self.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BrokerError("request body must be valid JSON", code="invalid_json") from exc
        if not isinstance(value, dict):
            raise BrokerError("request JSON must be an object", code="invalid_request")
        return value


def _json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _response(status: int, payload: Any) -> bytes:
    body = _json_bytes(payload)
    reason = _STATUS_REASONS.get(status, "Unknown")
    head = (
        f"HTTP/1.1 {status} {reason}\r\n"
        "Content-Type: application/json; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Cache-Control: no-store\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii")
    return head + body


def _error_response(exc: BrokerError) -> bytes:
    return _response(exc.status, exc.to_payload())


def _internal_error_response(exc: Exception) -> bytes:
    return _response(
        500, {"error": {"code": "internal_error", "message": str(exc)}}
    )


def _scope_from_request(data: dict[str, Any]) -> Any:
    if "scope" in data:
        return data["scope"]
    if "channels" in data or "prefixes" in data:
        return {
            "channels": data.get("channels", []),
            "prefixes": data.get("prefixes", []),
        }
    return {}


async def _read_request(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> _Request | None:
    request_line = await reader.readline()
    if not request_line:
        return None
    try:
        parts = request_line.decode("latin-1").strip().split(" ")
        method, target, _version = parts[0], parts[1], parts[2]
    except (UnicodeDecodeError, IndexError):
        await _write(writer, _response(
            400, {"error": {"code": "bad_request", "message": "malformed request line"}}
        ))
        return None

    headers: dict[str, str] = {}
    while True:
        line = await reader.readline()
        if not line or line in (b"\r\n", b"\n"):
            break
        try:
            name, _, value = line.decode("latin-1").partition(":")
        except UnicodeDecodeError:
            continue
        headers[name.strip().lower()] = value.strip()

    length = 0
    raw_length = headers.get("content-length")
    if raw_length:
        try:
            length = int(raw_length)
        except ValueError:
            await _write(writer, _response(
                400, {"error": {"code": "bad_request", "message": "invalid Content-Length"}}
            ))
            return None
    if length > MAX_REQUEST_BYTES:
        await _write(writer, _response(
            413, {"error": {"code": "payload_too_large", "message": "request body is too large"}}
        ))
        return None
    body = await reader.readexactly(length) if length else b""

    parsed = urlparse(target)
    path = unquote(parsed.path).rstrip("/") or "/"
    return _Request(method, path, parse_qs(parsed.query), body)


async def _write(writer: asyncio.StreamWriter, data: bytes) -> None:
    try:
        writer.write(data)
        await writer.drain()
    except (ConnectionResetError, BrokenPipeError):
        pass


async def _dispatch(broker: Broker, executor: ThreadPoolExecutor, req: _Request) -> bytes:
    path = req.path
    query = req.query

    if req.method in ("GET", "HEAD"):
        if path in ("/", "/health", "/v1/health"):
            return _response(200, await _run(executor, broker.health))

        if path == "/v1/commit-log":
            limit = int(req.query_first("limit", "100"))
            after = req.query_first("after_seq")
            after_seq = int(after) if after is not None else None
            return _response(
                200,
                {
                    "commits": await _run(
                        executor, broker.commit_log, limit=limit, after_seq=after_seq
                    )
                },
            )

        if path == "/v1/subscriptions":
            return _response(
                200, {"subscriptions": await _run(executor, broker.list_subscriptions)}
            )

        if path == "/v1/admin/cleanup":
            return _response(200, await _run(executor, broker.cleanup_report))

        if path == "/v1/admin/metrics":
            health = await _run(executor, broker.health)
            return _response(
                200,
                {
                    "stats": health["stats"],
                    "commit_seq": health["commit_seq"],
                    "waiting_requests": health["waiting_requests"],
                    "db_read_connections": health["db_read_connections"],
                },
            )

        parts = [part for part in path.split("/") if part]

        if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions" and parts[2] == "by-name":
            return _response(
                200, await _run(executor, broker.get_subscription_by_name, parts[3])
            )

        if len(parts) == 3 and parts[0] == "v1" and parts[1] == "subscriptions":
            return _response(200, await _run(executor, broker.get_subscription, parts[2]))

        if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions" and parts[3] == "next":
            wait = float(req.query_first("wait_seconds", "0"))
            result = await broker.next_delivery_async(
                parts[2], wait_seconds=wait, executor=executor
            )
            return _response(200, result)

        return _response(404, {"error": {"code": "not_found", "message": f"unknown path {path!r}"}})

    if req.method == "POST":
        data = req.json_body()

        if path == "/v1/publish":
            body_bytes: bytes | None = None
            if data.get("body_base64") is not None:
                try:
                    body_bytes = base64.b64decode(str(data["body_base64"]), validate=True)
                except Exception as exc:
                    raise BrokerError("body_base64 must be valid base64", code="invalid_body") from exc
            result = await _run(
                executor,
                broker.publish_event,
                channel=data.get("channel"),
                body=data.get("body", data.get("message", data.get("payload"))),
                event_type=data.get("event_type", "event"),
                headers=data.get("headers"),
                body_bytes=body_bytes,
                body_encoding=data.get("body_encoding"),
                source=data.get("source", "api"),
                event_id=data.get("event_id"),
            )
            return _response(201, result)

        if path == "/v1/subscriptions":
            result = await _run(
                executor,
                broker.create_subscription,
                name=data.get("name"),
                scope=_scope_from_request(data),
                subscription_id=data.get("subscription_id") or data.get("id"),
            )
            return _response(201, result)

        if path == "/v1/admin/cleanup":
            result = await _run(
                executor,
                broker.cleanup,
                dry_run=bool(data.get("dry_run", False)),
                batch_size=data.get("batch_size", 200),
                max_batches=data.get("max_batches", 0),
                batch_delay_seconds=data.get("batch_delay_seconds", 0.0),
            )
            return _response(200, result)

        parts = [part for part in path.split("/") if part]
        if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions":
            sub_id = parts[2]
            action = parts[3]

            if action == "scope":
                result = await _run(
                    executor,
                    broker.change_scope,
                    sub_id,
                    _scope_from_request(data),
                    reason=data.get("reason", "scope_changed"),
                )
                return _response(200, result)

            if action == "next":
                result = await broker.next_delivery_async(
                    sub_id,
                    wait_seconds=data.get("wait_seconds", 0.0),
                    executor=executor,
                )
                return _response(200, result)

            if action == "ack":
                if data.get("subscription_id") and str(data["subscription_id"]) != sub_id:
                    raise BrokerError(
                        "subscription_id in body does not match URL",
                        code="subscription_mismatch",
                    )
                result = await _run(
                    executor,
                    broker.acknowledge,
                    sub_id,
                    data.get("delivery_id", data.get("deliveryId", "")),
                )
                return _response(200, result)

        return _response(404, {"error": {"code": "not_found", "message": f"unknown path {path!r}"}})

    return _response(
        404, {"error": {"code": "not_found", "message": f"unsupported method {req.method!r}"}}
    )


async def _run(executor: ThreadPoolExecutor, func: Any, *args: Any, **kwargs: Any) -> Any:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(executor, lambda: func(*args, **kwargs))


def make_connection_handler(
    broker: Broker, executor: ThreadPoolExecutor
):
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req = await _read_request(reader, writer)
            if req is None:
                return
            try:
                response = await _dispatch(broker, executor, req)
            except BrokerError as exc:
                response = _error_response(exc)
            except (ValueError, sqlite3.Error) as exc:
                response = _internal_error_response(exc)
            if req.method == "HEAD":
                # Preserve the headers/content-length, omit the body.
                head, _, _body = response.partition(b"\r\n\r\n")
                response = head + b"\r\n\r\n"
            await _write(writer, response)
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        except Exception as exc:  # noqa: BLE001 - never let one request kill the loop
            try:
                await _write(writer, _internal_error_response(exc))
            except Exception:  # noqa: BLE001
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
                pass

    return handle


async def _serve_async(broker: Broker, host: str, port: int) -> None:
    executor = ThreadPoolExecutor(max_workers=REQUEST_THREADS, thread_name_prefix="broker-http")
    server = await asyncio.start_server(
        make_connection_handler(broker, executor), host, port, limit=2 * 1024 * 1024
    )
    actual_host, actual_port = server.sockets[0].getsockname()[:2]
    print(
        f"BROKER_READY http://{actual_host}:{actual_port} db={broker.db_path} "
        f"pid={os.getpid()}",
        flush=True,
    )
    try:
        async with server:
            await server.serve_forever()
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def serve(broker: Broker, host: str = "127.0.0.1", port: int = 18080) -> None:
    try:
        asyncio.run(_serve_async(broker, host, port))
    except KeyboardInterrupt:
        print("\n[broker] shutting down", flush=True)
    finally:
        broker.close()
