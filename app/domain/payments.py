"""Payment webhook HMAC-SHA256 verification and idempotent processing."""

from __future__ import annotations

import hashlib
import hmac
import re
import time
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

import asyncpg

from app.domain.orders import OrderEventSnapshot, fetch_order_event_snapshot
from app.errors import AppError
from app.infra.db import run_with_tx_retry
from app.logging_config import order_id_var

WEBHOOK_MAX_AGE_SECONDS = 300
_HEX_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_DIGITS_RE = re.compile(r"^[0-9]+$")

WebhookOutcome = Literal[
    "processed",
    "duplicate",
    "ignored",
    "already_paid",
    "refund_required",
]


@dataclass(frozen=True)
class WebhookResult:
    """Outcome returned to the payment provider webhook caller."""

    status: WebhookOutcome
    order_id: str | None = None
    payment_status: str | None = None
    tracking_snapshot: OrderEventSnapshot | None = None


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Compute hex HMAC-SHA256(secret, '<t>.<raw_body>')."""
    signed_payload = f"{timestamp}.".encode("ascii") + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def parse_signature_header(header_value: str | None) -> tuple[int, list[str]]:
    """Parse 't=<unix>,v1=<hex>' strictly, raising 401 AppError if missing or malformed."""
    if not header_value or not header_value.strip():
        raise AppError(401, "INVALID_SIGNATURE", "Missing X-Signature header")

    timestamp_str: str | None = None
    v1_signatures: list[str] = []

    for part in header_value.split(","):
        piece = part.strip()
        if not piece or "=" not in piece:
            raise AppError(401, "INVALID_SIGNATURE", "Malformed X-Signature header")
        key, value = piece.split("=", 1)
        key = key.strip()
        value = value.strip()
        if key == "t":
            if timestamp_str is not None or not _DIGITS_RE.match(value):
                raise AppError(401, "INVALID_SIGNATURE", "Malformed X-Signature timestamp")
            timestamp_str = value
        elif key == "v1":
            if not _HEX_SHA256_RE.match(value):
                raise AppError(401, "INVALID_SIGNATURE", "Malformed X-Signature digest")
            v1_signatures.append(value.lower())
        else:
            raise AppError(401, "INVALID_SIGNATURE", "Unexpected parameter in X-Signature header")

    if timestamp_str is None or not v1_signatures:
        raise AppError(401, "INVALID_SIGNATURE", "X-Signature must include t and v1")

    return int(timestamp_str), v1_signatures


def verify_webhook_signature(
    *,
    secret: str,
    header_value: str | None,
    raw_body: bytes,
    now_unix: int | None = None,
) -> int:
    """Verify HMAC-SHA256 signature first (401), then timestamp freshness within 300s (400)."""
    if not secret:
        raise AppError(
            503,
            "WEBHOOK_NOT_CONFIGURED",
            "Payment webhook secret is not configured",
            headers={"Retry-After": "30"},
        )

    timestamp, candidate_sigs = parse_signature_header(header_value)
    expected = compute_webhook_signature(secret, timestamp, raw_body)

    matched = False
    for sig in candidate_sigs:
        if hmac.compare_digest(expected, sig):
            matched = True
    if not matched:
        raise AppError(401, "INVALID_SIGNATURE", "Invalid webhook signature")

    current = int(time.time()) if now_unix is None else now_unix
    if abs(current - timestamp) > WEBHOOK_MAX_AGE_SECONDS:
        raise AppError(
            400,
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook timestamp is outside the 300 second tolerance window",
        )

    return timestamp


async def process_payment_succeeded(
    pool: asyncpg.Pool,
    *,
    event_id: str,
    order_id: str,
    amount: int,
) -> WebhookResult:
    """Atomically record payment_events and mark order payment_status in one transaction."""
    try:
        normalized_order_id = str(UUID(order_id))
    except ValueError as exc:
        raise AppError(400, "VALIDATION_ERROR", "data.order_id must be a valid UUID") from exc

    order_id_var.set(normalized_order_id)

    async def _op(conn: asyncpg.Connection) -> WebhookResult:
        # Lock order first so FK insert into payment_events can return 404 cleanly on unknown order.
        order_row = await conn.fetchrow(
            """
            SELECT id, status, payment_status, total
            FROM orders
            WHERE id = $1::uuid
            FOR UPDATE
            """,
            normalized_order_id,
        )
        if order_row is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

        inserted_event = await conn.fetchval(
            """
            INSERT INTO payment_events (event_id, order_id, amount)
            VALUES ($1, $2::uuid, $3::integer)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            event_id,
            normalized_order_id,
            amount,
        )
        if inserted_event is None:
            return WebhookResult(status="duplicate")

        expected_amount = int(order_row["total"])
        if amount != expected_amount:
            # Raising rolls back the payment_events insert above.
            raise AppError(
                422,
                "PAYMENT_AMOUNT_MISMATCH",
                "Payment amount does not match order total",
                details={"expected": expected_amount, "received": amount},
            )

        current_payment_status = str(order_row["payment_status"])
        current_order_status = str(order_row["status"])

        if current_payment_status == "SUCCEEDED":
            return WebhookResult(
                status="already_paid",
                order_id=normalized_order_id,
                payment_status="SUCCEEDED",
            )

        if current_order_status == "CANCELLED":
            await conn.execute(
                """
                UPDATE orders
                SET payment_status = 'REFUND_REQUIRED', updated_at = now()
                WHERE id = $1::uuid
                """,
                normalized_order_id,
            )
            snapshot = await fetch_order_event_snapshot(conn, normalized_order_id)
            return WebhookResult(
                status="refund_required",
                order_id=normalized_order_id,
                payment_status="REFUND_REQUIRED",
                tracking_snapshot=snapshot,
            )

        await conn.execute(
            """
            UPDATE orders
            SET payment_status = 'SUCCEEDED', updated_at = now()
            WHERE id = $1::uuid
            """,
            normalized_order_id,
        )
        snapshot = await fetch_order_event_snapshot(conn, normalized_order_id)
        return WebhookResult(
            status="processed",
            order_id=normalized_order_id,
            payment_status="SUCCEEDED",
            tracking_snapshot=snapshot,
        )

    return await run_with_tx_retry(pool, _op)
