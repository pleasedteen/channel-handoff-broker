"""Small standard-library HTTP client for the broker API."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class BrokerClientError(RuntimeError):
    def __init__(self, message: str, *, status: int | None = None, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.payload = payload


class BrokerClient:
    def __init__(self, base_url: str = "http://127.0.0.1:18080", timeout: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
    ) -> Any:
        url = self.base_url + path
        if query:
            url += "?" + urllib.parse.urlencode(
                {key: str(value) for key, value in query.items() if value is not None}
            )
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
                if not raw:
                    return {}
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except json.JSONDecodeError:
                payload = {"raw": raw.decode("utf-8", errors="replace")}
            message = payload.get("error", {}).get("message", str(exc)) if isinstance(payload, dict) else str(exc)
            raise BrokerClientError(message, status=exc.code, payload=payload) from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BrokerClientError(f"cannot connect to broker at {url}: {exc}") from exc

    # Health / audit
    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def commit_log(self, limit: int = 200, after_seq: int | None = None) -> list[dict[str, Any]]:
        payload = self._request(
            "GET", "/v1/commit-log", query={"limit": limit, "after_seq": after_seq}
        )
        return payload["commits"]

    def metrics(self) -> dict[str, Any]:
        return self._request("GET", "/v1/admin/metrics")

    # Subscriptions
    def create_subscription(
        self,
        name: str | None = None,
        scope: Any = None,
        *,
        subscription_id: str | None = None,
        lease_enabled: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if scope is not None:
            body["scope"] = scope
        if subscription_id is not None:
            body["subscription_id"] = subscription_id
        if lease_enabled:
            body["lease_enabled"] = True
        return self._request("POST", "/v1/subscriptions", body)

    def get_subscription(self, subscription_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}")

    def get_subscription_by_name(self, name: str) -> dict[str, Any]:
        return self._request(
            "GET", f"/v1/subscriptions/by-name/{urllib.parse.quote(name, safe='')}"
        )

    def list_subscriptions(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/subscriptions")["subscriptions"]

    def ensure_subscription(
        self, name: str, scope: Any = None, *, lease_enabled: bool = False
    ) -> dict[str, Any]:
        try:
            return self.get_subscription_by_name(name)
        except BrokerClientError as exc:
            if exc.status == 404:
                return self.create_subscription(name=name, scope=scope, lease_enabled=lease_enabled)
            raise

    def change_scope(self, subscription_id: str, scope: Any, reason: str = "scope_changed") -> dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/scope",
            {"scope": scope, "reason": reason},
        )

    # Publishing
    def publish(
        self,
        channel: str,
        body: Any = None,
        *,
        event_type: str = "event",
        headers: dict[str, Any] | None = None,
        event_id: str | None = None,
        source: str = "client",
        body_base64: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"channel": channel, "event_type": event_type, "source": source}
        if body is not None:
            payload["body"] = body
        if headers is not None:
            payload["headers"] = headers
        if event_id is not None:
            payload["event_id"] = event_id
        if body_base64 is not None:
            payload["body_base64"] = body_base64
        return self._request("POST", "/v1/publish", payload)

    # Delivery / acknowledgement
    def next_delivery(
        self,
        subscription_id: str,
        wait_seconds: float = 0.0,
        *,
        lease_token: str | None = None,
        lease_generation: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"wait_seconds": wait_seconds}
        if lease_token is not None:
            body["lease_token"] = lease_token
            body["lease_generation"] = lease_generation
        return self._request(
            "POST",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/next",
            body,
        )

    def ack(
        self,
        subscription_id: str,
        delivery_id: str,
        *,
        lease_token: str | None = None,
        lease_generation: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"delivery_id": delivery_id}
        if lease_token is not None:
            body["lease_token"] = lease_token
            body["lease_generation"] = lease_generation
        return self._request(
            "POST",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/ack",
            body,
        )

    # Lease (primary/standby mode)
    def acquire_lease(
        self,
        subscription_id: str,
        *,
        holder: str | None = None,
        lease_ms: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if holder is not None:
            body["holder"] = holder
        if lease_ms is not None:
            body["lease_ms"] = lease_ms
        return self._request(
            "POST",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/lease",
            body,
        )

    def lease_status(self, subscription_id: str) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/lease",
        )

    def release_lease(
        self,
        subscription_id: str,
        *,
        lease_token: str,
        lease_generation: int,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/subscriptions/{urllib.parse.quote(subscription_id, safe='')}/lease-release",
            {"lease_token": lease_token, "lease_generation": lease_generation},
        )

    # Cleanup
    def cleanup(
        self,
        *,
        dry_run: bool = False,
        batch_size: int = 200,
        max_batches: int = 0,
        batch_delay_seconds: float = 0.0,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/cleanup",
            {
                "dry_run": dry_run,
                "batch_size": batch_size,
                "max_batches": max_batches,
                "batch_delay_seconds": batch_delay_seconds,
            },
        )

    def cleanup_report(self) -> dict[str, Any]:
        return self._request("GET", "/v1/admin/cleanup")
