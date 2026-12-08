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
        # Audit trail of the rules actually applied to each claimed item and
        # the exact delivery id acknowledged.  Tests and operators can use it
        # to verify handoff ordering and confirmation targets after reconnect
        # or a lost ack response.
        self.rule_history: list[dict[str, Any]] = []
        self.ack_history: list[dict[str, Any]] = []

    def ensure_subscription(self) -> dict[str, Any]:
        subscription = self.client.ensure_subscription(
            self.name, {"channels": self.requested_scope["channels"], "prefixes": self.requested_scope["prefixes"]}
        )
        self.subscription_id = subscription["subscription_id"]
        # If the stable subscription already consumed its creation marker in
        # an earlier run, adopt its persisted scope immediately.
        self.local_scope = subscription.get("scope") or self.requested_scope
        self.output(
            f"[duty:{self.name}] connected subscription={self.subscription_id} "
            f"ack_position={subscription['ack_position']} scope={json.dumps(self.local_scope, ensure_ascii=False, sort_keys=True)}"
        )
        return subscription

    def _record_rule(
        self, delivery: dict[str, Any], scope: dict[str, list[str]], source: str
    ) -> None:
        self.rule_history.append(
            {
                "kind": delivery["kind"],
                "seq": delivery.get("seq"),
                "position": delivery.get("position"),
                "item_ref": delivery.get("item_ref"),
                "delivery_id": delivery.get("delivery_id"),
                "scope": scope,
                "scope_source": source,
            }
        )

    def handle_marker(self, delivery: dict[str, Any]) -> None:
        new_scope = delivery["scope"]
        # Markers are the ordered rule-switch points: applying the marker's own
        # scope here keeps rule changes in commit/delivery order even after a
        # reconnect that adopted the subscription's newest scope.
        self.local_scope = new_scope
        self.markers_seen += 1
        self._record_rule(delivery, new_scope, "marker")
        self.output(
            f"[duty:{self.name}] HANDOFF marker={delivery['marker_id']} "
            f"revision={delivery['revision']} seq={delivery['seq']} "
            f"position={delivery['position']} -> new_rules="
            f"{json.dumps(new_scope, ensure_ascii=False, sort_keys=True)}"
        )

    def handle_event(self, delivery: dict[str, Any]) -> None:
        self.events_seen += 1
        # The broker attaches the scope that was effective when this event was
        # committed (the latest marker before its seq).  That historical scope
        # is the rule the duty program must use for THIS claimed event; the
        # subscription's current scope may already be several revisions ahead
        # (and another client may have advanced the cursor while we were
        # reconnecting).  Fall back to the last applied marker scope only for
        # servers that do not embed the field.
        historical_scope = delivery.get("scope")
        if isinstance(historical_scope, dict):
            rule_scope = historical_scope
            source = "event_historical_scope"
            self.local_scope = rule_scope
        elif self.local_scope is not None:
            rule_scope = self.local_scope
            source = "last_marker_scope"
        else:
            rule_scope = self.requested_scope
            source = "requested_scope"
            self.local_scope = rule_scope
        self._record_rule(delivery, rule_scope, source)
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
            f"event_id={delivery['event_id']} rules="
            f"{json.dumps(rule_scope, ensure_ascii=False, sort_keys=True)} "
            f"body={body_text!r}"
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

        ack = self.client.ack(self.subscription_id, delivery["delivery_id"])
        self.ack_history.append(
            {
                "delivery_id": delivery["delivery_id"],
                "item_ref": delivery.get("item_ref"),
                "ack_position": ack.get("ack_position"),
                "duplicate": bool(ack.get("duplicate")),
            }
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
