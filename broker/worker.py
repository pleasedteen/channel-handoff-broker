"""Example duty-program worker.

The worker is a plain HTTP client: it connects to the broker, owns one stable
subscription name, strictly processes the current delivery item, and only
acknowledges that exact ``delivery_id``.  A scope marker is applied to the
worker's local routing/filter rules before later events are processed.
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable

from .client import BrokerClient, BrokerClientError
from .scope import normalize_scope, scope_matches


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
        # Backlog events are expected to match the rules in effect at the last
        # acknowledgement; count any violation so the self-test can assert it.
        self.scope_mismatches = 0

    def ensure_subscription(self) -> dict[str, Any]:
        subscription = self.client.ensure_subscription(
            self.name, {"channels": self.requested_scope["channels"], "prefixes": self.requested_scope["prefixes"]}
        )
        self.subscription_id = subscription["subscription_id"]
        # On (re)connect the local rules must be the scope in effect at the
        # last acknowledged item, not the subscription's current scope: a scope
        # change may have been committed while this worker was offline.  Any
        # older backlog belongs to the pre-change scope and is processed under
        # it; the worker adopts the new scope only when it consumes the next
        # handoff marker.  ``scope_at_ack`` is the broker's durable answer and
        # falls back to the requested scope for a fresh subscription.
        self.local_scope = (
            subscription.get("scope_at_ack")
            or subscription.get("scope")
            or self.requested_scope
        )
        self.output(
            f"[duty:{self.name}] connected subscription={self.subscription_id} "
            f"ack_position={subscription['ack_position']} "
            f"scope_at_ack={json.dumps(self.local_scope, ensure_ascii=False, sort_keys=True)}"
        )
        return subscription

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
        if self.local_scope is not None and not scope_matches(
            self.local_scope, delivery["channel"]
        ):
            self.scope_mismatches += 1
            self.output(
                f"[duty:{self.name}] SCOPE_MISMATCH position={delivery['position']} "
                f"seq={delivery['seq']} channel={delivery['channel']} "
                f"rules={json.dumps(self.local_scope, ensure_ascii=False, sort_keys=True)}"
            )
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

        response = self.client.next_delivery(
            self.subscription_id, wait_seconds=self.poll_wait_seconds
        )
        delivery = response.get("delivery")
        if delivery is None:
            return False

        if delivery["kind"] == "marker":
            self.handle_marker(delivery)
        else:
            self.handle_event(delivery)

        try:
            ack = self.client.ack(self.subscription_id, delivery["delivery_id"])
        except BrokerClientError as exc:
            # A lost ack reply is ambiguous: the broker may already have
            # committed the cursor advance.  Re-read the durable cursor and
            # resume from the actual committed result instead of re-processing.
            self._recover_from_ambiguous_ack(delivery, exc)
            return True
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

    def _recover_from_ambiguous_ack(
        self, delivery: dict[str, Any], exc: BrokerClientError
    ) -> None:
        try:
            subscription = self.client.get_subscription(self.subscription_id or self.name)
        except BrokerClientError:
            # Broker is still unreachable; keep the item unacknowledged and
            # let the outer reconnect loop retry.  The cursor is durable and
            # an uncommitted claim can be re-claimed.
            raise exc
        if int(subscription["ack_position"]) >= int(delivery["position"]):
            # The acknowledgement did commit before the reply was lost.  The
            # cursor has advanced to (or past) this item's position.
            self.output(
                f"[duty:{self.name}] ack reply lost for {delivery['delivery_id']}; "
                f"broker already committed ack_position={subscription['ack_position']}"
            )
            self.processed_items += 1
            if subscription.get("scope_at_ack"):
                self.local_scope = subscription["scope_at_ack"]
            return
        # Not committed: nothing advanced, the current item is still
        # re-claimable with /next.  Do not count it as processed.
        self.output(
            f"[duty:{self.name}] ack for {delivery['delivery_id']} did not commit "
            f"({exc}); item remains re-claimable"
        )

    def run_forever(self, *, reconnect_delay: float = 0.5) -> None:
        self.ensure_subscription()
        while self.max_items is None or self.processed_items < self.max_items:
            try:
                had_item = self.run_once()
                if not had_item:
                    # The server long-polls for poll_wait_seconds; a short
                    # local yield avoids a tight retry loop if wait is zero.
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
