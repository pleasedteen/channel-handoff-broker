"""Core broker domain logic and durable delivery semantics."""

from __future__ import annotations

import base64
import bisect
import json
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

from .accounting import WriteMeter
from .errors import BrokerError, ConflictError, NotFoundError
from .scope import (
    ScopeError,
    canonical_scope_json,
    normalize_scope,
    parse_scope_json,
    scope_matches,
)
from .storage import Store


def utc_now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def new_id(prefix: str) -> str:
    return f"{prefix}_{secrets.token_hex(8)}"


class Broker:
    """SQLite-backed broker with append-only commit ordering."""

    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        self.store = Store(self.db_path)
        self.started_at = utc_now_iso()
        self._stats_lock = threading.Lock()
        self._stats = {
            "published": 0,
            "scope_changes": 0,
            "acknowledgements": 0,
            "cleanup_deleted_bodies": 0,
            "cleanup_deleted_bytes": 0,
        }

    def close(self) -> None:
        self.store.close()

    @contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialize process-local write transactions and assign commit order."""
        self.store.write_lock.acquire()
        conn = self.store.write_conn
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            self.store.write_lock.release()

    def _bump_stat(self, key: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + amount

    def stats(self) -> dict[str, Any]:
        with self._stats_lock:
            return dict(self._stats)

    # ------------------------------------------------------------------ reads

    def health(self) -> dict[str, Any]:
        conn = self.store.read_conn()
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key = 'commit_seq'"
            ).fetchone()
            commit_seq = int(row["value"]) if row else 0
        finally:
            conn.close()
        return {
            "status": "ok",
            "service": "local-message-broker",
            "version": "1.0.0",
            "db_path": self.db_path,
            "started_at": self.started_at,
            "commit_seq": commit_seq,
            "stats": self.stats(),
        }

    def commit_log(self, limit: int = 100, after_seq: int | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 10_000))
        conn = self.store.read_conn()
        try:
            if after_seq is None:
                rows = conn.execute(
                    "SELECT seq, kind, ref, detail_json, created_at "
                    "FROM commit_log ORDER BY seq ASC LIMIT ?",
                    (limit,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT seq, kind, ref, detail_json, created_at "
                    "FROM commit_log WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                    (int(after_seq), limit),
                ).fetchall()
        finally:
            conn.close()
        result = []
        for row in rows:
            item = dict(row)
            if item.get("detail_json"):
                try:
                    item["detail"] = json.loads(item["detail_json"])
                except json.JSONDecodeError:
                    item["detail"] = None
            result.append(item)
        return result

    def _scope_in_effect(
        self, conn: sqlite3.Connection, sub_id: str, at_seq: int
    ) -> dict[str, list[str]] | None:
        row = conn.execute(
            """
            SELECT scope_json FROM scope_markers
             WHERE subscription_id = ? AND seq <= ?
             ORDER BY seq DESC
             LIMIT 1
            """,
            (sub_id, at_seq),
        ).fetchone()
        if row is None:
            return None
        return parse_scope_json(row["scope_json"])

    def subscription_dict(
        self, conn: sqlite3.Connection, row: sqlite3.Row
    ) -> dict[str, Any]:
        scope = parse_scope_json(row["current_scope_json"])
        acked_item_seq = (
            int(row["acked_item_seq"]) if row["acked_item_seq"] is not None else None
        )
        # Scope in effect at the durable ack cursor.  When nothing has been
        # acknowledged yet this is the scope of the creation marker
        # (``created_seq``); otherwise it is the latest handoff marker at or
        # before the last acknowledged item.  A reconnecting worker must
        # replay any older backlog under this scope and only adopt a newer
        # scope when it consumes the next marker, never by reading the
        # subscription's *current* (possibly already advanced) scope.
        anchor_seq = acked_item_seq if acked_item_seq is not None else int(row["created_seq"])
        scope_at_ack = self._scope_in_effect(conn, row["id"], anchor_seq) or scope
        return {
            "subscription_id": row["id"],
            "id": row["id"],
            "name": row["name"],
            "scope": scope,
            "scope_json": row["current_scope_json"],
            "scope_revision": int(row["current_revision"]),
            "created_seq": int(row["created_seq"]),
            "ack_position": int(row["ack_position"]),
            "acked_delivery_id": row["acked_delivery_id"],
            "acked_item_ref": row["acked_item_ref"],
            "acked_item_seq": acked_item_seq,
            "scope_at_ack": scope_at_ack,
            "status": row["status"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def resolve_subscription_id(self, key: str) -> str:
        """Resolve either a generated subscription id or a stable duty name."""
        if not isinstance(key, str) or not key.strip():
            raise NotFoundError("subscription key is required", code="subscription_not_found")
        key = key.strip()
        conn = self.store.read_conn()
        try:
            row = conn.execute(
                "SELECT id FROM subscriptions WHERE id = ? OR name = ? LIMIT 1",
                (key, key),
            ).fetchone()
            if row is None:
                raise NotFoundError(
                    f"subscription {key!r} not found", code="subscription_not_found"
                )
            return str(row["id"])
        finally:
            conn.close()

    def get_subscription(self, sub_id: str) -> dict[str, Any]:
        conn = self.store.read_conn()
        try:
            row = conn.execute(
                "SELECT * FROM subscriptions WHERE id = ? OR name = ? LIMIT 1",
                (sub_id, sub_id),
            ).fetchone()
            if row is None:
                raise NotFoundError(
                    f"subscription {sub_id!r} not found", code="subscription_not_found"
                )
            return self.subscription_dict(conn, row)
        finally:
            conn.close()

    def get_subscription_by_name(self, name: str) -> dict[str, Any]:
        conn = self.store.read_conn()
        try:
            row = conn.execute(
                "SELECT * FROM subscriptions WHERE name = ?", (name,)
            ).fetchone()
            if row is None:
                raise NotFoundError(
                    f"subscription named {name!r} not found",
                    code="subscription_name_not_found",
                )
            return self.subscription_dict(conn, row)
        finally:
            conn.close()

    def list_subscriptions(self) -> list[dict[str, Any]]:
        conn = self.store.read_conn()
        try:
            rows = conn.execute(
                "SELECT * FROM subscriptions ORDER BY created_seq ASC, id ASC"
            ).fetchall()
            return [self.subscription_dict(conn, row) for row in rows]
        finally:
            conn.close()

    def matching_subscription_ids(self, event_seq: int, channel: str) -> list[str]:
        """Return subscriptions whose effective scope at ``event_seq`` matches."""
        conn = self.store.read_conn()
        try:
            rows = conn.execute(
                """
                SELECT s.id AS id, m.scope_json AS scope_json
                  FROM subscriptions AS s
                  JOIN scope_markers AS m
                    ON m.id = (
                        SELECT m2.id
                          FROM scope_markers AS m2
                         WHERE m2.subscription_id = s.id
                           AND m2.seq < ?
                         ORDER BY m2.seq DESC
                         LIMIT 1
                    )
                """,
                (event_seq,),
            ).fetchall()
        finally:
            conn.close()
        return [
            row["id"]
            for row in rows
            if scope_matches(parse_scope_json(row["scope_json"]), channel)
        ]

    # --------------------------------------------------------- subscriptions

    def create_subscription(
        self,
        name: str | None = None,
        scope: Any = None,
        subscription_id: str | None = None,
    ) -> dict[str, Any]:
        try:
            normalized = normalize_scope(scope)
        except ScopeError as exc:
            raise BrokerError(str(exc), status=400, code="invalid_scope") from exc
        scope_json = canonical_scope_json(normalized)
        sub_id = subscription_id or new_id("sub")
        if name is None or not str(name).strip():
            name = f"duty-{secrets.token_hex(4)}"
        name = str(name).strip()

        meter = WriteMeter()
        now = utc_now_iso()
        seq = 0
        marker_id = new_id("mkr")
        try:
            with self.write_transaction() as conn:
                existing = conn.execute(
                    "SELECT id FROM subscriptions WHERE id = ? OR name = ?",
                    (sub_id, name),
                ).fetchone()
                if existing is not None:
                    raise ConflictError(
                        "subscription id or name already exists",
                        code="subscription_exists",
                        details={"existing_id": existing["id"]},
                    )

                seq = self.store.next_commit_seq(conn, meter)
                detail_json = canonical_scope_json(
                    {"marker_id": marker_id, "revision": 1, "reason": "created"}
                )
                self.store.insert_commit_log(
                    conn,
                    seq=seq,
                    kind="subscription_created",
                    ref=sub_id,
                    created_at=now,
                    detail_json=detail_json,
                    meter=meter,
                )
                self.store.insert_subscription(
                    conn,
                    sub_id=sub_id,
                    name=name,
                    scope_json=scope_json,
                    revision=1,
                    created_seq=seq,
                    created_at=now,
                    meter=meter,
                )
                self.store.insert_scope_marker(
                    conn,
                    marker_id=marker_id,
                    sub_id=sub_id,
                    revision=1,
                    seq=seq,
                    reason="created",
                    scope_json=scope_json,
                    created_at=now,
                    meter=meter,
                )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(
                "subscription id or name already exists", code="subscription_exists"
            ) from exc

        result = self.get_subscription(sub_id)
        result.update(
            {
                "commit_seq": seq,
                "marker_id": marker_id,
                "change": "created",
                "logical_write_bytes": meter.total_bytes,
                "write_accounting": meter.as_dict(),
            }
        )
        return result

    def get_or_create_subscription(
        self, name: str, scope: Any = None
    ) -> dict[str, Any]:
        try:
            return self.get_subscription_by_name(name)
        except NotFoundError:
            try:
                return self.create_subscription(name=name, scope=scope)
            except ConflictError:
                return self.get_subscription_by_name(name)

    def change_scope(
        self, sub_id: str, scope: Any, *, reason: str = "scope_changed"
    ) -> dict[str, Any]:
        try:
            normalized = normalize_scope(scope)
        except ScopeError as exc:
            raise BrokerError(str(exc), status=400, code="invalid_scope") from exc
        sub_id = self.resolve_subscription_id(sub_id)
        scope_json = canonical_scope_json(normalized)

        meter = WriteMeter()
        now = utc_now_iso()
        seq = 0
        marker_id = new_id("mkr")
        previous_scope: dict[str, list[str]] = {}
        revision = 1

        try:
            with self.write_transaction() as conn:
                row = conn.execute(
                    "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
                ).fetchone()
                if row is None:
                    raise NotFoundError(
                        f"subscription {sub_id!r} not found",
                        code="subscription_not_found",
                    )
                previous_scope = parse_scope_json(row["current_scope_json"])
                revision = int(row["current_revision"]) + 1
                seq = self.store.next_commit_seq(conn, meter)

                detail_json = canonical_scope_json(
                    {
                        "marker_id": marker_id,
                        "revision": revision,
                        "reason": reason,
                        "previous_scope": previous_scope,
                        "new_scope": normalized,
                    }
                )
                self.store.insert_commit_log(
                    conn,
                    seq=seq,
                    kind="scope_changed",
                    ref=marker_id,
                    created_at=now,
                    detail_json=detail_json,
                    meter=meter,
                )
                self.store.insert_scope_marker(
                    conn,
                    marker_id=marker_id,
                    sub_id=sub_id,
                    revision=revision,
                    seq=seq,
                    reason=reason,
                    scope_json=scope_json,
                    created_at=now,
                    meter=meter,
                )
                self.store.update_subscription_scope(
                    conn,
                    sub_id=sub_id,
                    scope_json=scope_json,
                    revision=revision,
                    updated_at=now,
                    meter=meter,
                )
        except sqlite3.IntegrityError as exc:
            raise ConflictError("scope marker conflict", code="scope_marker_conflict") from exc

        self._bump_stat("scope_changes")
        result = self.get_subscription(sub_id)
        result.update(
            {
                "change": reason,
                "commit_seq": seq,
                "marker_id": marker_id,
                "marker_seq": seq,
                "scope_revision": revision,
                "previous_scope": previous_scope,
                "scope": normalized,
                "committed_at": now,
                "logical_write_bytes": meter.total_bytes,
                "write_accounting": meter.as_dict(),
            }
        )
        return result

    # --------------------------------------------------------------- publish

    def publish_event(
        self,
        channel: str,
        body: Any = None,
        *,
        event_type: str = "event",
        headers: dict[str, Any] | None = None,
        body_bytes: bytes | None = None,
        body_encoding: str | None = None,
        source: str = "api",
        event_id: str | None = None,
    ) -> dict[str, Any]:
        if not isinstance(channel, str) or not channel.strip():
            raise BrokerError("channel must be a non-empty string", code="invalid_channel")
        channel = channel.strip()
        if len(channel) > 256:
            raise BrokerError("channel is too long (max 256)", code="invalid_channel")
        if not isinstance(event_type, str) or not event_type.strip():
            raise BrokerError("event_type must be a non-empty string", code="invalid_event_type")
        if len(event_type) > 128:
            raise BrokerError("event_type is too long (max 128)", code="invalid_event_type")

        if body_bytes is not None:
            raw_body = bytes(body_bytes)
            encoding = body_encoding or "application/octet-stream"
        elif isinstance(body, str):
            raw_body = body.encode("utf-8")
            encoding = body_encoding or "text/utf-8"
        elif body is None:
            raw_body = b""
            encoding = body_encoding or "text/utf-8"
        else:
            raw_body = canonical_scope_json(body).encode("utf-8")
            encoding = body_encoding or "application/json"

        if headers is None:
            headers = {}
        if not isinstance(headers, dict):
            raise BrokerError("headers must be a JSON object", code="invalid_headers")
        headers_json = canonical_scope_json(headers)

        if event_id is None:
            event_id = "evt_" + uuid.uuid4().hex
        elif not isinstance(event_id, str) or not event_id.strip():
            raise BrokerError("event_id must be a non-empty string", code="invalid_event_id")
        event_id = event_id.strip()

        meter = WriteMeter()
        now = utc_now_iso()
        seq = 0
        try:
            with self.write_transaction() as conn:
                seq = self.store.next_commit_seq(conn, meter)
                self.store.insert_commit_log(
                    conn,
                    seq=seq,
                    kind="event_published",
                    ref=event_id,
                    created_at=now,
                    meter=meter,
                )
                self.store.insert_event(
                    conn,
                    seq=seq,
                    event_id=event_id,
                    channel=channel,
                    event_type=event_type,
                    headers_json=headers_json,
                    body_encoding=encoding,
                    body=raw_body,
                    body_size=len(raw_body),
                    source=source,
                    created_at=now,
                    meter=meter,
                )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(
                f"event_id {event_id!r} already exists", code="event_exists"
            ) from exc

        matched_ids = self.matching_subscription_ids(seq, channel)
        self._bump_stat("published")
        return {
            "event_id": event_id,
            "commit_seq": seq,
            "channel": channel,
            "event_type": event_type,
            "headers": headers,
            "body_bytes": len(raw_body),
            "body_encoding": encoding,
            "committed_at": now,
            "matched_subscription_count": len(matched_ids),
            "matched_subscription_ids": matched_ids,
            "logical_write_bytes": meter.total_bytes,
            "write_accounting": meter.as_dict(),
        }

    # -------------------------------------------------------------- delivery

    @staticmethod
    def _event_item(row: sqlite3.Row) -> dict[str, Any]:
        body_value: Any = None
        body_base64: str | None = None
        body_available = bool(row["body_deleted"]) == 0 and row["body"] is not None

        if body_available:
            raw = bytes(row["body"])
            encoding = row["body_encoding"]
            if encoding == "application/json":
                try:
                    body_value = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    body_value = raw.decode("utf-8", errors="replace")
            elif encoding == "application/octet-stream":
                body_base64 = base64.b64encode(raw).decode("ascii")
            else:
                body_value = raw.decode("utf-8", errors="replace")

        try:
            headers = json.loads(row["headers_json"])
        except json.JSONDecodeError:
            headers = {}

        return {
            "kind": "event",
            "seq": int(row["seq"]),
            "event_id": row["event_id"],
            "channel": row["channel"],
            "event_type": row["event_type"],
            "headers": headers,
            "body": body_value,
            "body_base64": body_base64,
            "body_encoding": row["body_encoding"],
            "body_size": int(row["body_size"]),
            "body_available": body_available,
            "body_deleted": bool(row["body_deleted"]),
            "source": row["source"],
            "committed_at": row["created_at"],
            "item_ref": f"event:{int(row['seq'])}",
        }

    def _build_stream(self, conn: sqlite3.Connection, sub_row: sqlite3.Row) -> list[dict[str, Any]]:
        sub_id = sub_row["id"]
        markers = conn.execute(
            "SELECT * FROM scope_markers WHERE subscription_id = ? ORDER BY seq ASC",
            (sub_id,),
        ).fetchall()
        marker_seqs = [int(marker["seq"]) for marker in markers]

        items: list[dict[str, Any]] = []
        for marker in markers:
            items.append(
                {
                    "kind": "marker",
                    "seq": int(marker["seq"]),
                    "marker_id": marker["id"],
                    "revision": int(marker["revision"]),
                    "reason": marker["reason"],
                    "scope": parse_scope_json(marker["scope_json"]),
                    "scope_json": marker["scope_json"],
                    "committed_at": marker["created_at"],
                    "item_ref": f"marker:{marker['id']}",
                }
            )

        # Events at or before subscription creation cannot be delivered to a
        # newly established subscription.  Scope resolution below enforces the
        # stronger "effective scope at event commit" rule.
        events = conn.execute(
            "SELECT * FROM events WHERE seq > ? ORDER BY seq ASC",
            (int(sub_row["created_seq"]),),
        ).fetchall()
        for event in events:
            marker_index = bisect.bisect_left(marker_seqs, int(event["seq"])) - 1
            if marker_index < 0:
                continue
            effective_scope = parse_scope_json(markers[marker_index]["scope_json"])
            if not scope_matches(effective_scope, event["channel"]):
                continue
            items.append(self._event_item(event))

        items.sort(key=lambda item: item["seq"])
        for position, item in enumerate(items, start=1):
            item["position"] = position
            # Delivery ids are deterministic in (subscription, position) and
            # therefore remain stable across process restarts and upgrades.
            item["delivery_id"] = f"dlv:{sub_id}:{position}"
        return items

    @staticmethod
    def _item_identity(item: dict[str, Any]) -> tuple[str, int, str]:
        """The immutable identity a delivery id was minted for."""
        return (item["kind"], int(item["seq"]), item["item_ref"])

    def next_delivery(
        self, sub_id: str, wait_seconds: float = 0.0
    ) -> dict[str, Any]:
        try:
            wait = float(wait_seconds or 0.0)
        except (TypeError, ValueError) as exc:
            raise BrokerError("wait_seconds must be a number", code="invalid_wait") from exc
        wait = max(0.0, min(wait, 30.0))
        sub_id = self.resolve_subscription_id(sub_id)
        deadline = time.monotonic() + wait

        while True:
            # Cheap read-only probe first so long-polling an empty stream does
            # not serialize with concurrent publishers/scope changes.
            conn = self.store.read_conn()
            try:
                row = conn.execute(
                    "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
                ).fetchone()
                if row is None:
                    raise NotFoundError(
                        f"subscription {sub_id!r} not found",
                        code="subscription_not_found",
                    )
                items = self._build_stream(conn, row)
                ack_position = int(row["ack_position"])
                has_item = ack_position < len(items)
            finally:
                conn.close()

            if has_item:
                # Atomically re-derive the current item and durably record the
                # claim in one write transaction, so the item handed out and
                # the ledger entry always reflect one consistent committed
                # state even if a scope change or publish commits concurrently.
                with self.write_transaction() as conn:
                    row = conn.execute(
                        "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
                    ).fetchone()
                    if row is None:
                        raise NotFoundError(
                            f"subscription {sub_id!r} not found",
                            code="subscription_not_found",
                        )
                    items = self._build_stream(conn, row)
                    ack_position = int(row["ack_position"])
                    if ack_position >= len(items):
                        # Another consumer acknowledged the item in the
                        # meantime; fall through to the normal empty path.
                        empty = {
                            "delivery": None,
                            "ack_position": ack_position,
                            "next_position": ack_position + 1,
                            "stream_length": len(items),
                        }
                    else:
                        delivery = dict(items[ack_position])
                        self.store.insert_delivery_claim(
                            conn,
                            sub_id=sub_id,
                            delivery_id=delivery["delivery_id"],
                            position=delivery["position"],
                            item_kind=delivery["kind"],
                            item_seq=int(delivery["seq"]),
                            item_ref=delivery["item_ref"],
                            claimed_at=utc_now_iso(),
                        )
                        return {
                            "delivery": delivery,
                            "ack_position": ack_position,
                            "next_position": ack_position + 1,
                            "stream_length": len(items),
                        }
            else:
                empty = {
                    "delivery": None,
                    "ack_position": ack_position,
                    "next_position": ack_position + 1,
                    "stream_length": len(items),
                }

            if wait <= 0 or time.monotonic() >= deadline:
                return empty
            time.sleep(0.03)

    def acknowledge(self, sub_id: str, delivery_id: str) -> dict[str, Any]:
        if not isinstance(delivery_id, str) or not delivery_id.strip():
            raise BrokerError("delivery_id is required", code="invalid_delivery_id")
        delivery_id = delivery_id.strip()
        sub_id = self.resolve_subscription_id(sub_id)
        acked_at = utc_now_iso()

        with self.write_transaction() as conn:
            row = conn.execute(
                "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(
                    f"subscription {sub_id!r} not found",
                    code="subscription_not_found",
                )

            ack_position = int(row["ack_position"])
            items = self._build_stream(conn, row)
            current = items[ack_position] if ack_position < len(items) else None

            # Only the exact item that was actually handed out at a given
            # position may advance that position's cursor.  The durable claim
            # ledger is authoritative: if a claim exists for this delivery id
            # it must point at the current cursor and its identity must still
            # match.  For databases upgraded from before the ledger (no claim
            # row) a deterministic delivery id that exactly describes the
            # current item is accepted and the claim is backfilled, so
            # previously working confirms keep working after an upgrade.
            claim = self.store.get_delivery_claim(
                conn, sub_id=sub_id, delivery_id=delivery_id
            )
            claimed_identity: tuple[str, int, str] | None = None
            claim_position: int | None = None
            if claim is not None:
                claim_position = int(claim["position"])
                claimed_identity = (
                    claim["item_kind"],
                    int(claim["item_seq"]),
                    claim["item_ref"],
                )

            can_advance = False
            if current is not None and delivery_id == current["delivery_id"]:
                current_identity = self._item_identity(current)
                if claimed_identity is None:
                    can_advance = True
                elif (
                    claim_position == int(current["position"])
                    and claimed_identity == current_identity
                ):
                    can_advance = True

            if can_advance:
                new_position = ack_position + 1
                if claimed_identity is None:
                    self.store.insert_delivery_claim(
                        conn,
                        sub_id=sub_id,
                        delivery_id=delivery_id,
                        position=current["position"],
                        item_kind=current["kind"],
                        item_seq=int(current["seq"]),
                        item_ref=current["item_ref"],
                        claimed_at=acked_at,
                    )
                updated = self.store.update_ack_cursor(
                    conn,
                    sub_id=sub_id,
                    old_position=ack_position,
                    new_position=new_position,
                    delivery_id=delivery_id,
                    item_ref=current["item_ref"],
                    acked_item_seq=int(current["seq"]),
                    acked_at=acked_at,
                )
                if updated != 1:
                    raise ConflictError(
                        "ack cursor changed concurrently", code="ack_cursor_changed"
                    )
                self.store.insert_ack_log(
                    conn,
                    sub_id=sub_id,
                    position=new_position,
                    delivery_id=delivery_id,
                    item_type=current["kind"],
                    item_ref=current["item_ref"],
                    item_seq=int(current["seq"]),
                    acked_at=acked_at,
                )
                self._bump_stat("acknowledgements")
                return {
                    "acknowledged": True,
                    "duplicate": False,
                    "subscription_id": sub_id,
                    "ack_position": new_position,
                    "delivery_id": delivery_id,
                    "item": {
                        "position": current["position"],
                        "kind": current["kind"],
                        "seq": current["seq"],
                        "item_ref": current["item_ref"],
                    },
                    "acked_at": acked_at,
                }

            previous = conn.execute(
                """
                SELECT position, item_type, item_ref, item_seq
                  FROM ack_log
                 WHERE subscription_id = ? AND delivery_id = ?
                """,
                (sub_id, delivery_id),
            ).fetchone()
            if previous is not None:
                return {
                    "acknowledged": True,
                    "duplicate": True,
                    "subscription_id": sub_id,
                    "ack_position": ack_position,
                    "position": int(previous["position"]),
                    "delivery_id": delivery_id,
                    "acked_at": acked_at,
                }

            # The claim ledger may hold a same-position id whose underlying
            # item no longer matches because a concurrent scope change inserted
            # an item, shifting what sits at that position.  Such a claim is
            # not the current item and must be claimed again.
            current_delivery_id = current["delivery_id"] if current is not None else None
            raise ConflictError(
                "The requested delivery is not the current unacknowledged item; "
                "claim it again with /next before acknowledging.",
                code="ack_not_current",
                details={
                    "requested_delivery_id": delivery_id,
                    "current_delivery_id": current_delivery_id,
                    "ack_position": ack_position,
                    "claim_position": claim_position,
                },
            )

    # -------------------------------------------------------------- cleanup

    def _needed_event_seqs(self, conn: sqlite3.Connection) -> set[int]:
        needed: set[int] = set()
        sub_rows = conn.execute("SELECT id FROM subscriptions").fetchall()
        for summary in sub_rows:
            row = conn.execute(
                "SELECT * FROM subscriptions WHERE id = ?", (summary["id"],)
            ).fetchone()
            if row is None:
                continue
            items = self._build_stream(conn, row)
            ack_position = int(row["ack_position"])
            for item in items:
                if item["kind"] == "event" and int(item["position"]) > ack_position:
                    needed.add(int(item["seq"]))
        return needed

    def _reclaim_candidates(
        self, limit: int | None = None
    ) -> tuple[list[tuple[int, int]], set[int]]:
        conn = self.store.read_conn()
        try:
            needed = self._needed_event_seqs(conn)
            rows = conn.execute(
                "SELECT seq, body_size FROM events "
                "WHERE body_deleted = 0 AND body IS NOT NULL ORDER BY seq ASC"
            ).fetchall()
            eligible = [
                (int(row["seq"]), int(row["body_size"]))
                for row in rows
                if int(row["seq"]) not in needed
            ]
            if limit is not None:
                eligible = eligible[: max(0, int(limit))]
            return eligible, needed
        finally:
            conn.close()

    def cleanup_report(self) -> dict[str, Any]:
        conn = self.store.read_conn()
        try:
            totals = conn.execute(
                """
                SELECT
                  COUNT(*) AS total_events,
                  SUM(CASE WHEN body_deleted = 0 AND body IS NOT NULL THEN 1 ELSE 0 END)
                    AS stored_bodies,
                  SUM(CASE WHEN body_deleted = 1 THEN 1 ELSE 0 END) AS deleted_bodies,
                  COALESCE(SUM(CASE WHEN body_deleted = 0 AND body IS NOT NULL
                                    THEN body_size ELSE 0 END), 0) AS stored_bytes
                FROM events
                """
            ).fetchone()
            eligible, needed = self._reclaim_candidates()
            if needed:
                placeholders = ",".join("?" for _ in needed)
                needed_row = conn.execute(
                    f"""
                    SELECT COUNT(*) AS c, COALESCE(SUM(body_size), 0) AS bytes
                      FROM events
                     WHERE body_deleted = 0 AND body IS NOT NULL
                       AND seq IN ({placeholders})
                    """,
                    tuple(sorted(needed)),
                ).fetchone()
                needed_count = int(needed_row["c"])
                needed_bytes = int(needed_row["bytes"])
            else:
                needed_count = 0
                needed_bytes = 0
            return {
                "total_events": int(totals["total_events"] or 0),
                "stored_bodies": int(totals["stored_bodies"] or 0),
                "deleted_bodies_total": int(totals["deleted_bodies"] or 0),
                "stored_body_bytes": int(totals["stored_bytes"] or 0),
                "reclaimable_remaining": len(eligible),
                "reclaimable_remaining_bytes": sum(size for _, size in eligible),
                "retained_needed_bodies": needed_count,
                "retained_needed_bytes": needed_bytes,
            }
        finally:
            conn.close()

    def _delete_reclaim_batch(self, batch_size: int) -> dict[str, int]:
        candidates, _ = self._reclaim_candidates(limit=batch_size)
        seq_list = [seq for seq, _ in candidates]
        if not seq_list:
            return {"deleted_bodies": 0, "deleted_bytes": 0}

        reclaimed_at = utc_now_iso()
        with self.write_transaction() as conn:
            placeholders = ",".join("?" for _ in seq_list)
            rows = conn.execute(
                f"""
                SELECT seq, body_size FROM events
                 WHERE seq IN ({placeholders})
                   AND body_deleted = 0 AND body IS NOT NULL
                """,
                tuple(seq_list),
            ).fetchall()
            actual_seqs = [int(row["seq"]) for row in rows]
            deleted_bytes = sum(int(row["body_size"]) for row in rows)
            deleted_count = self.store.reclaim_event_bodies(
                conn, seq_list=actual_seqs, reclaimed_at=reclaimed_at
            )

        self._bump_stat("cleanup_deleted_bodies", deleted_count)
        self._bump_stat("cleanup_deleted_bytes", deleted_bytes)
        return {"deleted_bodies": deleted_count, "deleted_bytes": deleted_bytes}

    def cleanup(
        self,
        *,
        dry_run: bool = False,
        batch_size: int = 200,
        max_batches: int = 0,
        batch_delay_seconds: float = 0.0,
    ) -> dict[str, Any]:
        try:
            batch_size = int(batch_size)
            max_batches = int(max_batches)
            delay = float(batch_delay_seconds or 0.0)
        except (TypeError, ValueError) as exc:
            raise BrokerError("cleanup parameters must be numbers", code="invalid_cleanup") from exc
        if batch_size < 1 or batch_size > 10_000:
            raise BrokerError("batch_size must be between 1 and 10000", code="invalid_cleanup")
        if max_batches < 0:
            raise BrokerError("max_batches must be >= 0", code="invalid_cleanup")
        delay = max(0.0, min(delay, 5.0))

        if dry_run:
            report = self.cleanup_report()
            report.update({"dry_run": True, "deleted_bodies": 0, "deleted_bytes": 0, "batches": 0})
            return report

        deleted_bodies = 0
        deleted_bytes = 0
        batches = 0
        while True:
            if max_batches and batches >= max_batches:
                break
            batch = self._delete_reclaim_batch(batch_size)
            if batch["deleted_bodies"] == 0:
                break
            batches += 1
            deleted_bodies += batch["deleted_bodies"]
            deleted_bytes += batch["deleted_bytes"]
            if delay:
                time.sleep(delay)

        report = self.cleanup_report()
        report.update(
            {
                "dry_run": False,
                "batches": batches,
                "deleted_bodies": deleted_bodies,
                "deleted_bytes": deleted_bytes,
                "batch_size": batch_size,
                "max_batches": max_batches,
            }
        )
        return report
