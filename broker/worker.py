"""Example duty-program worker.

The worker is a plain HTTP client: it connects to the broker, owns one stable
subscription name, strictly processes the current delivery item, and only
acknowledges that exact ``delivery_id``.  A scope marker is applied to the
worker's local routing/filter rules before later events are processed.

Optional primary/standby mode
-----------------------------
Pass ``lease_enabled=True`` to run this worker under a renewable lease.  Any
number of workers may run the same subscription; only the holder of the live
lease is allowed to claim and acknowledge items.  A background heartbeat renews
the lease while a single item is being processed, so a slow item never hands
over as long as renewals continue.  When the incumbent is unreachable and its
eligibility deadline passes, a standby automatically claims the lease and
resumes from the first unacknowledged stream item, preserving backlog and
handoff-marker order.  Requests from a previous tenure (even with the same
``delivery_id``) carry a stale token/generation and are rejected.
"""

from __future__ import annotations

import json
import os
import secrets
import threading
import time
from typing import Any, Callable

from .client import BrokerClient, BrokerClientError
from .scope import normalize_scope


class DutyWorker:
    def __init__(
        self,
        client: BrokerClient,
        name: str,
        scope: Any = None,
        *,
        poll_wait_seconds: float = 1.0,
        max_items: int | None = None,
        output: Callable[[str], None] = print,
        lease_enabled: bool = False,
        lease_ms: int = 3000,
        holder: str | None = None,
    ) -> None:
        self.client = client
        self.name = name
        self.requested_scope = normalize_scope(scope or {"channels": [name]})
        self.poll_wait_seconds = max(0.0, min(float(poll_wait_seconds), 30.0))
        self.max_items = max_items
        self.output = output
        self.subscription_id: str | None = None
        self.local_scope: dict[str, list[str]] | None = None
        self.processed_items = 0
        self.markers_seen = 0
        self.events_seen = 0

        self.lease_enabled = bool(lease_enabled)
        self.lease_ms = max(100, int(lease_ms))
        # Holder identity must be unique per running process: renewal is only
        # granted to the live holder, so two standby processes sharing a name
        # must not be able to refresh each other's lease.
        self.holder = (
            str(holder).strip()
            if holder
            else f"{name}@{os.getpid()}-{secrets.token_hex(3)}"
        )
        self.lease_token: str | None = None
        self.lease_generation: int | None = None
        self._lease_lock = threading.Lock()
        self._stop_heartbeat = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

    # ----------------------------------------------------------- connection

    def ensure_subscription(self) -> dict[str, Any]:
        subscription = self.client.ensure_subscription(
            self.name,
            {
                "channels": self.requested_scope["channels"],
                "prefixes": self.requested_scope["prefixes"],
            },
            lease_enabled=self.lease_enabled,
        )
        self.subscription_id = subscription["subscription_id"]
        # If the stable subscription already consumed its creation marker in
        # an earlier run, adopt its persisted scope immediately.
        self.local_scope = subscription.get("scope") or self.requested_scope
        if subscription.get("lease_enabled") and not self.lease_enabled:
            self.output(
                f"[duty:{self.name}] WARNING: subscription uses lease mode; "
                "run this worker with --lease"
            )
        self.output(
            f"[duty:{self.name}] connected subscription={self.subscription_id} "
            f"ack_position={subscription['ack_position']} "
            f"scope={json.dumps(self.local_scope, ensure_ascii=False, sort_keys=True)}"
            + (
                f" lease_enabled holder={self.holder}"
                if subscription.get("lease_enabled", False)
                else ""
            )
        )
        return subscription

    # ---------------------------------------------------------------- lease

    def try_acquire_lease(self) -> bool:
        """Try to become/renew the primary. Returns False while a peer holds it."""
        assert self.subscription_id is not None
        try:
            result = self.client.acquire_lease(
                self.subscription_id, holder=self.holder, lease_ms=self.lease_ms
            )
        except BrokerClientError as exc:
            code = (
                exc.payload.get("error", {}).get("code")
                if isinstance(exc.payload, dict)
                else None
            )
            if exc.status == 409 and code == "lease_not_available":
                return False
            raise
        with self._lease_lock:
            was_primary = self.lease_token is not None
            self.lease_token = result["lease_token"]
            self.lease_generation = int(result["lease_generation"])
        if result.get("lease_acquired"):
            self.output(
                f"[duty:{self.name}] PRIMARY lease acquired holder={self.holder} "
                f"generation={result['lease_generation']} expires_ms={result['lease_expires_ms']}"
            )
        elif not was_primary:
            self.output(
                f"[duty:{self.name}] PRIMARY lease confirmed holder={self.holder} "
                f"generation={result['lease_generation']}"
            )
        return True

    def lease_credentials(self) -> tuple[str | None, int | None]:
        with self._lease_lock:
            return self.lease_token, self.lease_generation

    def _heartbeat_loop(self) -> None:
        # Renew at one third of the lease so a slow item never expires while
        # the incumbent is healthy.
        interval = max(0.05, self.lease_ms / 1000.0 / 3.0)
        while not self._stop_heartbeat.wait(interval):
            try:
                self.try_acquire_lease()
            except BrokerClientError as exc:
                self.output(f"[duty:{self.name}] lease renewal failed: {exc}")
            except Exception as exc:  # noqa: BLE001 - keep heartbeat alive
                self.output(f"[duty:{self.name}] lease renewal error: {exc}")

    def start_heartbeat(self) -> None:
        if not self.lease_enabled or self._heartbeat_thread is not None:
            return
        self._stop_heartbeat.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="duty-lease-heartbeat", daemon=True
        )
        self._heartbeat_thread.start()

    def stop_heartbeat(self) -> None:
        self._stop_heartbeat.set()
        thread = self._heartbeat_thread
        if thread is not None:
            thread.join(timeout=max(1.0, self.lease_ms / 1000.0))
        self._heartbeat_thread = None

    def release_lease(self) -> None:
        token, generation = self.lease_credentials()
        if token is None or generation is None or self.subscription_id is None:
            return
        try:
            self.client.release_lease(
                self.subscription_id, lease_token=token, lease_generation=generation
            )
            self.output(f"[duty:{self.name}] lease released generation={generation}")
        except BrokerClientError as exc:
            self.output(f"[duty:{self.name}] lease release skipped: {exc}")
        finally:
            with self._lease_lock:
                self.lease_token = None
                self.lease_generation = None

    # -------------------------------------------------------------- handling

    def handle_marker(self, delivery: dict[str, Any]) -> None:
        new_scope = delivery["scope"]
        self.local_scope = new_scope
        self.markers_seen += 1
        self.output(
            f"[duty:{self.name}] HANDOFF marker={delivery['marker_id']} "
            f"revision={delivery['revision']} seq={delivery['seq']} "
            f"position={delivery['position']} -> new_rules="
            f"{json.dumps(new_scope, ensure_ascii=False, sort_keys=True)}"
        )

    def handle_event(self, delivery: dict[str, Any]) -> None:
        self.events_seen += 1
        body = delivery.get("body")
        if isinstance(body, (dict, list)):
            body_text = json.dumps(body, ensure_ascii=False, sort_keys=True)
        elif body is None and delivery.get("body_base64"):
            body_text = f"<base64 {delivery['body_size']} bytes>"
        else:
            body_text = str(body)
        if len(body_text) > 160:
            body_text = body_text[:157] + "..."
        self.output(
            f"[duty:{self.name}] EVENT position={delivery['position']} seq={delivery['seq']} "
            f"channel={delivery['channel']} type={delivery['event_type']} "
            f"event_id={delivery['event_id']} body={body_text!r}"
        )

    def run_once(self) -> bool:
        """Claim and process one current item. Returns False when queue empty."""
        if self.subscription_id is None:
            self.ensure_subscription()
        assert self.subscription_id is not None

        if self.lease_enabled and self.lease_credentials()[0] is None:
            # Standby: wait until the live lease expires, then take over.  The
            # caller backs off before retrying so a passive standby does not
            # hammer the broker with rejected lease requests.
            return self.try_acquire_lease() and self._process_one()

        return self._process_one()

    def _process_one(self) -> bool:
        assert self.subscription_id is not None
        token, generation = self.lease_credentials()

        try:
            response = self.client.next_delivery(
                self.subscription_id,
                wait_seconds=self.poll_wait_seconds,
                lease_token=token if self.lease_enabled else None,
                lease_generation=generation if self.lease_enabled else None,
            )
        except BrokerClientError as exc:
            code = (
                exc.payload.get("error", {}).get("code")
                if isinstance(exc.payload, dict)
                else None
            )
            if self.lease_enabled and code in ("stale_lease", "lease_expired", "lease_required"):
                self.output(
                    f"[duty:{self.name}] lease no longer valid ({code}); re-acquiring"
                )
                with self._lease_lock:
                    self.lease_token = None
                    self.lease_generation = None
                return False
            raise

        delivery = response.get("delivery")
        if delivery is None:
            return False

        if delivery["kind"] == "marker":
            self.handle_marker(delivery)
        else:
            self.handle_event(delivery)

        ack = self.client.ack(
            self.subscription_id,
            delivery["delivery_id"],
            lease_token=token if self.lease_enabled else None,
            lease_generation=generation if self.lease_enabled else None,
        )
        if ack.get("duplicate"):
            self.output(
                f"[duty:{self.name}] duplicate ack accepted for {delivery['delivery_id']}"
            )
        else:
            self.output(
                f"[duty:{self.name}] ACK {delivery['delivery_id']} -> "
                f"ack_position={ack['ack_position']}"
            )
        self.processed_items += 1
        return True

    def run_forever(self, *, reconnect_delay: float = 0.5) -> None:
        self.ensure_subscription()
        self.start_heartbeat()
        try:
            while self.max_items is None or self.processed_items < self.max_items:
                try:
                    had_item = self.run_once()
                    if not had_item:
                        # The server long-polls for poll_wait_seconds; a short
                        # local yield avoids a tight retry loop if wait is zero.
                        # A standby waiting for an absent incumbent backs off
                        # further so the poll does not race the takeover race.
                        if self.lease_enabled and self.lease_credentials()[0] is None:
                            time.sleep(max(0.05, self.lease_ms / 1000.0 / 6.0))
                        else:
                            time.sleep(0.05)
                except BrokerClientError as exc:
                    self.output(
                        f"[duty:{self.name}] connection/API error: {exc}; "
                        f"reconnecting in {reconnect_delay:.1f}s (cursor is durable)"
                    )
                    time.sleep(reconnect_delay)
                    try:
                        self.ensure_subscription()
                    except BrokerClientError:
                        pass
                except KeyboardInterrupt:
                    self.output(f"[duty:{self.name}] stopped after {self.processed_items} items")
                    break
        finally:
            self.stop_heartbeat()
            if self.lease_enabled and self.lease_credentials()[0] is not None:
                # Any graceful stop gives up the lease so an idle standby can
                # take over immediately without waiting for expiry.
                self.release_lease()
