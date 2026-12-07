"""HTTP JSON interface for the local broker."""

from __future__ import annotations

import base64
import json
import os
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .broker import Broker
from .errors import BrokerError

MAX_REQUEST_BYTES = 64 * 1024 * 1024


class BrokerHTTPHandler(BaseHTTPRequestHandler):
    server_version = "LocalMessageBroker/1.0"
    protocol_version = "HTTP/1.1"

    @property
    def broker(self) -> Broker:
        return self.server.broker  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args: Any) -> None:
        # Keep startup and manual use informative; tests capture stderr.
        try:
            print(f"[http] {self.address_string()} - {fmt % args}", flush=True)
        except Exception:
            pass

    # ------------------------------------------------------------- helpers

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_error(self, error: BrokerError) -> None:
        self._send_json(error.status, error.to_payload())

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length > MAX_REQUEST_BYTES:
            raise BrokerError("request body is too large", status=413, code="payload_too_large")
        raw = self.rfile.read(length) if length else b""
        if not raw:
            return {}
        try:
            value = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BrokerError("request body must be valid JSON", code="invalid_json") from exc
        if not isinstance(value, dict):
            raise BrokerError("request JSON must be an object", code="invalid_request")
        return value

    def _query(self) -> dict[str, str]:
        parsed = urlparse(self.path)
        return {key: values[0] for key, values in parse_qs(parsed.query).items()}

    @staticmethod
    def _scope_from_request(data: dict[str, Any]) -> Any:
        if "scope" in data:
            return data["scope"]
        if "channels" in data or "prefixes" in data:
            return {
                "channels": data.get("channels", []),
                "prefixes": data.get("prefixes", []),
            }
        return {}

    @staticmethod
    def _int_or_none(value: Any) -> int | None:
        if value is None or value == "":
            return None
        return int(value)

    # -------------------------------------------------------------- GET

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = unquote(parsed.path).rstrip("/") or "/"
        query = self._query()
        try:
            if path in ("/", "/health", "/v1/health"):
                self._send_json(200, self.broker.health())
                return

            if path == "/v1/commit-log":
                limit = int(query.get("limit", "100"))
                after = query.get("after_seq")
                after_seq = int(after) if after is not None else None
                self._send_json(
                    200,
                    {"commits": self.broker.commit_log(limit=limit, after_seq=after_seq)},
                )
                return

            if path == "/v1/subscriptions":
                self._send_json(200, {"subscriptions": self.broker.list_subscriptions()})
                return

            if path == "/v1/admin/cleanup":
                self._send_json(200, self.broker.cleanup_report())
                return

            if path == "/v1/admin/metrics":
                health = self.broker.health()
                self._send_json(
                    200,
                    {"stats": health["stats"], "commit_seq": health["commit_seq"]},
                )
                return

            parts = [part for part in path.split("/") if part]
            # /v1/subscriptions/by-name/<name>
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions" and parts[2] == "by-name":
                self._send_json(200, self.broker.get_subscription_by_name(parts[3]))
                return

            # /v1/subscriptions/<id>
            if len(parts) == 3 and parts[0] == "v1" and parts[1] == "subscriptions":
                self._send_json(200, self.broker.get_subscription(parts[2]))
                return

            # /v1/subscriptions/<id>/next?wait_seconds=...
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions" and parts[3] == "next":
                wait = float(query.get("wait_seconds", "0"))
                self._send_json(
                    200,
                    self.broker.next_delivery(
                        parts[2],
                        wait_seconds=wait,
                        lease_token=query.get("lease_token"),
                        lease_generation=self._int_or_none(query.get("lease_generation")),
                    ),
                )
                return

            # /v1/subscriptions/<id>/lease
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions" and parts[3] == "lease":
                self._send_json(200, self.broker.lease_status(parts[2]))
                return

            self._send_json(404, {"error": {"code": "not_found", "message": f"unknown path {path!r}"}})
        except BrokerError as exc:
            self._send_error(exc)
        except (ValueError, sqlite3.Error) as exc:
            self._send_json(500, {"error": {"code": "internal_error", "message": str(exc)}})

    # ------------------------------------------------------------- POST

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = unquote(parsed.path).rstrip("/") or "/"
        try:
            data = self._read_json()

            if path == "/v1/publish":
                body_bytes: bytes | None = None
                if data.get("body_base64") is not None:
                    try:
                        body_bytes = base64.b64decode(str(data["body_base64"]), validate=True)
                    except Exception as exc:
                        raise BrokerError("body_base64 must be valid base64", code="invalid_body") from exc
                result = self.broker.publish_event(
                    channel=data.get("channel"),
                    body=data.get("body", data.get("message", data.get("payload"))),
                    event_type=data.get("event_type", "event"),
                    headers=data.get("headers"),
                    body_bytes=body_bytes,
                    body_encoding=data.get("body_encoding"),
                    source=data.get("source", "api"),
                    event_id=data.get("event_id"),
                )
                self._send_json(201, result)
                return

            if path == "/v1/subscriptions":
                result = self.broker.create_subscription(
                    name=data.get("name"),
                    scope=self._scope_from_request(data),
                    subscription_id=data.get("subscription_id") or data.get("id"),
                    lease_enabled=bool(data.get("lease_enabled", False)),
                )
                self._send_json(201, result)
                return

            if path == "/v1/admin/cleanup":
                dry_run = bool(data.get("dry_run", False))
                result = self.broker.cleanup(
                    dry_run=dry_run,
                    batch_size=data.get("batch_size", 200),
                    max_batches=data.get("max_batches", 0),
                    batch_delay_seconds=data.get("batch_delay_seconds", 0.0),
                )
                self._send_json(200, result)
                return

            parts = [part for part in path.split("/") if part]
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "subscriptions":
                sub_id = parts[2]
                action = parts[3]

                if action == "scope":
                    result = self.broker.change_scope(
                        sub_id,
                        self._scope_from_request(data),
                        reason=data.get("reason", "scope_changed"),
                    )
                    self._send_json(200, result)
                    return

                if action == "next":
                    result = self.broker.next_delivery(
                        sub_id,
                        wait_seconds=data.get("wait_seconds", 0.0),
                        lease_token=data.get("lease_token"),
                        lease_generation=self._int_or_none(
                            data.get("lease_generation", data.get("leaseGeneration"))
                        ),
                    )
                    self._send_json(200, result)
                    return

                if action == "ack":
                    if data.get("subscription_id") and str(data["subscription_id"]) != sub_id:
                        raise BrokerError(
                            "subscription_id in body does not match URL",
                            code="subscription_mismatch",
                        )
                    result = self.broker.acknowledge(
                        sub_id,
                        data.get("delivery_id", data.get("deliveryId", "")),
                        lease_token=data.get("lease_token"),
                        lease_generation=self._int_or_none(
                            data.get("lease_generation", data.get("leaseGeneration"))
                        ),
                    )
                    self._send_json(200, result)
                    return

                if action == "lease":
                    result = self.broker.acquire_lease(
                        sub_id,
                        holder=data.get("holder"),
                        lease_ms=data.get("lease_ms", data.get("leaseMs")),
                    )
                    self._send_json(200, result)
                    return

                if action == "lease-release":
                    result = self.broker.release_lease(
                        sub_id,
                        lease_token=data.get("lease_token", ""),
                        lease_generation=self._int_or_none(
                            data.get("lease_generation", data.get("leaseGeneration"))
                        )
                        or 0,
                    )
                    self._send_json(200, result)
                    return

            self._send_json(404, {"error": {"code": "not_found", "message": f"unknown path {path!r}"}})
        except BrokerError as exc:
            self._send_error(exc)
        except (ValueError, sqlite3.Error) as exc:
            self._send_json(500, {"error": {"code": "internal_error", "message": str(exc)}})


def create_http_server(broker: Broker, host: str = "127.0.0.1", port: int = 18080) -> ThreadingHTTPServer:
    httpd = ThreadingHTTPServer((host, port), BrokerHTTPHandler)
    httpd.broker = broker  # type: ignore[attr-defined]
    httpd.daemon_threads = True
    return httpd


def serve(broker: Broker, host: str = "127.0.0.1", port: int = 18080) -> None:
    httpd = create_http_server(broker, host, port)
    actual_host, actual_port = httpd.server_address[:2]
    print(
        f"BROKER_READY http://{actual_host}:{actual_port} db={broker.db_path} "
        f"pid={os.getpid()}",
        flush=True,
    )
    try:
        httpd.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        print("\n[broker] shutting down", flush=True)
    finally:
        httpd.server_close()
        broker.close()
