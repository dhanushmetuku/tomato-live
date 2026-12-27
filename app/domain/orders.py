"""Order creation, idempotency, state machine, and transactional transition rules."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

import asyncpg

from app.errors import AppError
from app.infra.db import acquire_connection, run_with_tx_retry
from app.infra.security import Role, TokenClaims
from app.logging_config import order_id_var

OrderStatus = Literal[
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
]
PaymentStatus = Literal["PENDING", "SUCCEEDED", "REFUND_REQUIRED"]

VALID_ORDER_STATUSES: frozenset[str] = frozenset(
    {"PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"}
)

# Single source of truth for legal transitions: (from_status, to_status) -> allowed roles.
ORDER_TRANSITIONS: dict[tuple[OrderStatus, OrderStatus], frozenset[Role]] = {
    ("PLACED", "ACCEPTED"): frozenset({"restaurant"}),
    ("ACCEPTED", "READY"): frozenset({"restaurant"}),
    ("READY", "PICKED_UP"): frozenset({"rider"}),
    ("PICKED_UP", "DELIVERED"): frozenset({"rider"}),
    ("PLACED", "CANCELLED"): frozenset({"customer", "restaurant", "admin"}),
    ("ACCEPTED", "CANCELLED"): frozenset({"restaurant", "admin"}),
    ("READY", "CANCELLED"): frozenset({"restaurant", "admin"}),
}

_DELIVERY_BUFFER_MINUTES = 25
_MAX_INT32 = 2_147_483_647


@dataclass(frozen=True)
class OrderItem:
    """Line item supplied at order creation (client prices trusted until a menu API exists)."""

    name: str
    quantity: int
    unit_price: int


@dataclass(frozen=True)
class OrderRecord:
    """Full order projection returned by order endpoints."""

    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None
    status: OrderStatus
    payment_status: PaymentStatus
    total: int
    items: list[dict[str, Any]]
    drop_lat: float
    drop_lng: float
    created_at: datetime
    ready_at: datetime | None
    promised_at: datetime | None
    updated_at: datetime
    batch_group_id: str | None = None
    batch_stops: list[dict[str, Any]] | None = None
    tracking_snapshot: OrderEventSnapshot | None = None


@dataclass(frozen=True)
class OrderEventSnapshot:
    """Order + restaurant snapshot read inside a mutation tx for post-commit SSE publishing."""

    order_id: str
    customer_id: str
    status: OrderStatus
    payment_status: PaymentStatus
    rider_id: str | None
    rest_lat: float
    rest_lng: float
    prep_minutes: int
    drop_lat: float
    drop_lng: float
    created_at: datetime
    accepted_at: datetime | None
    batch_stops: list[dict[str, Any]] | None = None


async def fetch_order_event_snapshot(
    conn: asyncpg.Connection,
    order_id: str,
) -> OrderEventSnapshot | None:
    """Fetch order/restaurant fields for tracking on an already-acquired connection."""
    row = await conn.fetchrow(
        """
        SELECT
            o.id,
            o.customer_id,
            o.status,
            o.payment_status,
            o.rider_id,
            o.drop_lat,
            o.drop_lng,
            o.created_at,
            o.batch_stops,
            r.lat AS rest_lat,
            r.lng AS rest_lng,
            r.prep_minutes,
            (
                SELECT oe.at
                FROM order_events oe
                WHERE oe.order_id = o.id AND oe.to_status = 'ACCEPTED'
                ORDER BY oe.at ASC, oe.id ASC
                LIMIT 1
            ) AS accepted_at
        FROM orders o
        JOIN restaurants r ON r.id = o.restaurant_id
        WHERE o.id = $1::uuid
        """,
        order_id,
    )
    if row is None:
        return None
    raw_stops = row["batch_stops"]
    batch_stops: list[dict[str, Any]] | None = (
        json.loads(raw_stops)
        if isinstance(raw_stops, str)
        else (list(raw_stops) if raw_stops is not None else None)
    )
    return OrderEventSnapshot(
        order_id=str(row["id"]),
        customer_id=str(row["customer_id"]),
        status=cast(OrderStatus, row["status"]),
        payment_status=cast(PaymentStatus, row["payment_status"]),
        rider_id=str(row["rider_id"]) if row["rider_id"] is not None else None,
        rest_lat=float(row["rest_lat"]),
        rest_lng=float(row["rest_lng"]),
        prep_minutes=int(row["prep_minutes"]),
        drop_lat=float(row["drop_lat"]),
        drop_lng=float(row["drop_lng"]),
        created_at=row["created_at"],
        accepted_at=row["accepted_at"],
        batch_stops=batch_stops,
    )


@dataclass(frozen=True)
class CreateOrderResult:
    """Order creation outcome distinguishing fresh creation (201) from replay (200)."""

    order: OrderRecord
    created: bool


def compute_total(items: list[OrderItem]) -> int:
    """Compute integer order total on the server from item quantities and unit prices."""
    total = sum(item.quantity * item.unit_price for item in items)
    if total > _MAX_INT32:
        raise AppError(400, "VALIDATION_ERROR", "Order total exceeds maximum supported amount")
    return total


def compute_request_hash(
    restaurant_id: str,
    items: list[OrderItem],
    drop_lat: float | None,
    drop_lng: float | None,
) -> str:
    """Return a deterministic SHA-256 digest of the canonical order creation payload."""
    delivery: dict[str, float] | None = (
        {"lat": float(drop_lat), "lng": float(drop_lng)}
        if drop_lat is not None and drop_lng is not None
        else None
    )
    canonical = {
        "restaurant_id": restaurant_id.lower(),
        "items": [
            {"name": item.name, "quantity": item.quantity, "unit_price": item.unit_price}
            for item in items
        ],
        "delivery": delivery,
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def evaluate_transition(
    from_status: OrderStatus,
    to_status: OrderStatus,
    role: Role,
    payment_status: PaymentStatus,
) -> None:
    """Validate (from, to, role, payment) against ORDER_TRANSITIONS, raising AppError on fail."""
    allowed_roles = ORDER_TRANSITIONS.get((from_status, to_status))
    if allowed_roles is None:
        raise AppError(
            409,
            "ILLEGAL_TRANSITION",
            f"Cannot transition order from {from_status} to {to_status}",
            details={"from_status": from_status, "to_status": to_status},
        )
    if role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{role}' cannot transition order from {from_status} to {to_status}",
        )
    if (from_status, to_status) == ("PLACED", "ACCEPTED") and payment_status != "SUCCEEDED":
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order can only be accepted after payment succeeds",
            details={"payment_status": payment_status},
        )


def _row_to_order(row: asyncpg.Record) -> OrderRecord:
    raw_items = row["items"]
    items = json.loads(raw_items) if isinstance(raw_items, str) else list(raw_items)
    raw_stops = row["batch_stops"]
    batch_stops = (
        json.loads(raw_stops)
        if isinstance(raw_stops, str)
        else (list(raw_stops) if raw_stops is not None else None)
    )
    return OrderRecord(
        id=str(row["id"]),
        customer_id=str(row["customer_id"]),
        restaurant_id=str(row["restaurant_id"]),
        rider_id=str(row["rider_id"]) if row["rider_id"] is not None else None,
        status=cast(OrderStatus, row["status"]),
        payment_status=cast(PaymentStatus, row["payment_status"]),
        total=int(row["total"]),
        items=items,
        drop_lat=float(row["drop_lat"]),
        drop_lng=float(row["drop_lng"]),
        created_at=row["created_at"],
        ready_at=row["ready_at"],
        promised_at=row["promised_at"],
        updated_at=row["updated_at"],
        batch_group_id=str(row["batch_group_id"]) if row["batch_group_id"] is not None else None,
        batch_stops=batch_stops,
    )


def _is_authorized_for_order(actor: TokenClaims, row: asyncpg.Record) -> bool:
    if actor.role == "admin":
        return True
    if actor.role == "customer":
        return str(row["customer_id"]) == actor.actor_id
    if actor.role == "restaurant":
        return str(row["restaurant_id"]) == actor.actor_id
    if actor.role == "rider":
        return row["rider_id"] is not None and str(row["rider_id"]) == actor.actor_id
    return False


async def create_order(
    pool: asyncpg.Pool,
    *,
    customer_id: str,
    restaurant_id: str,
    items: list[OrderItem],
    drop_lat: float | None = None,
    drop_lng: float | None = None,
    idempotency_key: str,
) -> CreateOrderResult:
    """Create an order idempotently with atomic INSERT ... ON CONFLICT DO NOTHING."""
    normalized_key = idempotency_key.strip()
    if not normalized_key:
        raise AppError(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")
    if len(normalized_key) > 128:
        raise AppError(
            400,
            "VALIDATION_ERROR",
            "Idempotency-Key header must be at most 128 characters",
        )
    if (drop_lat is None) != (drop_lng is None):
        raise AppError(
            400,
            "VALIDATION_ERROR",
            "delivery must include both lat and lng when provided",
        )

    total = compute_total(items)
    request_hash = compute_request_hash(restaurant_id, items, drop_lat, drop_lng)
    items_payload = [
        {"name": item.name, "quantity": item.quantity, "unit_price": item.unit_price}
        for item in items
    ]
    items_json = json.dumps(items_payload)

    async def _op(conn: asyncpg.Connection) -> CreateOrderResult:
        # Insert only if the restaurant exists; conflicts on (customer_id, idempotency_key)
        # return no row so the follow-up SELECT handles concurrent duplicates safely.
        inserted = await conn.fetchrow(
            """
            INSERT INTO orders (
                customer_id, restaurant_id, status, payment_status, total,
                drop_lat, drop_lng, items, idempotency_key, request_hash, promised_at
            )
            SELECT
                $1::uuid,
                r.id,
                'PLACED',
                'PENDING',
                $3::integer,
                COALESCE(
                    $4::double precision,
                    CASE WHEN r.lat + 0.005 <= 90 THEN r.lat + 0.005 ELSE r.lat - 0.005 END
                ),
                COALESCE($5::double precision, r.lng),
                $6::jsonb,
                $7::text,
                $8::text,
                now() + make_interval(mins => r.prep_minutes + $9::integer)
            FROM restaurants r
            WHERE r.id = $2::uuid
            ON CONFLICT (customer_id, idempotency_key) DO NOTHING
            RETURNING
                id, customer_id, restaurant_id, rider_id, status, payment_status,
                total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                batch_group_id, batch_stops
            """,
            customer_id,
            restaurant_id,
            total,
            drop_lat,
            drop_lng,
            items_json,
            normalized_key,
            request_hash,
            _DELIVERY_BUFFER_MINUTES,
        )

        if inserted is not None:
            order_id = str(inserted["id"])
            await conn.execute(
                """
                INSERT INTO order_events (order_id, from_status, to_status, actor)
                VALUES ($1::uuid, NULL, 'PLACED', $2)
                """,
                order_id,
                f"customer:{customer_id}",
            )
            order_id_var.set(order_id)
            return CreateOrderResult(order=_row_to_order(inserted), created=True)

        existing = await conn.fetchrow(
            """
            SELECT
                id, customer_id, restaurant_id, rider_id, status, payment_status,
                total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                batch_group_id, batch_stops, request_hash
            FROM orders
            WHERE customer_id = $1::uuid AND idempotency_key = $2::text
            """,
            customer_id,
            normalized_key,
        )
        if existing is None:
            raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")

        if existing["request_hash"] != request_hash:
            raise AppError(
                422,
                "IDEMPOTENCY_KEY_REUSED",
                "Idempotency-Key was already used with a different request body",
            )

        order_id = str(existing["id"])
        order_id_var.set(order_id)
        return CreateOrderResult(order=_row_to_order(existing), created=False)

    return await run_with_tx_retry(pool, _op)


async def get_order(
    pool: asyncpg.Pool,
    *,
    order_id: str,
    actor: TokenClaims,
) -> OrderRecord:
    """Fetch a single order if the caller is authorized to view it."""
    async with acquire_connection(pool) as conn:
        row = await conn.fetchrow(
            """
            SELECT
                id, customer_id, restaurant_id, rider_id, status, payment_status,
                total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                batch_group_id, batch_stops
            FROM orders
            WHERE id = $1::uuid
            """,
            order_id,
        )
    if row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    if not _is_authorized_for_order(actor, row):
        raise AppError(403, "FORBIDDEN", "Not authorized to access this order")
    order_id_var.set(order_id)
    return _row_to_order(row)


async def transition_order_status(
    pool: asyncpg.Pool,
    *,
    order_id: str,
    target_status: str,
    actor: TokenClaims,
) -> OrderRecord:
    """Atomically validate and apply an order state transition under row locks."""
    if target_status not in VALID_ORDER_STATUSES:
        raise AppError(
            400,
            "VALIDATION_ERROR",
            f"Unknown order status '{target_status}'",
        )
    typed_target = cast(OrderStatus, target_status)
    order_id_var.set(order_id)

    async def _op(conn: asyncpg.Connection) -> OrderRecord:
        # Lock order: job -> order -> offer -> rider.
        locked_job_id: int | None = None
        if typed_target == "CANCELLED":
            locked_job_id = await conn.fetchval(
                """
                SELECT id FROM jobs
                WHERE kind = 'dispatch' AND order_id = $1::uuid
                FOR UPDATE
                """,
                order_id,
            )

        row = await conn.fetchrow(
            """
            SELECT
                id, customer_id, restaurant_id, rider_id, status, payment_status,
                total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                batch_group_id, batch_stops
            FROM orders
            WHERE id = $1::uuid
            FOR UPDATE
            """,
            order_id,
        )
        if row is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

        if not _is_authorized_for_order(actor, row):
            raise AppError(403, "FORBIDDEN", "Not authorized to modify this order")

        from_status = cast(OrderStatus, row["status"])
        payment_status = cast(PaymentStatus, row["payment_status"])
        evaluate_transition(from_status, typed_target, actor.role, payment_status)

        if typed_target == "READY":
            updated = await conn.fetchrow(
                """
                UPDATE orders
                SET status = $2, ready_at = now(), updated_at = now()
                WHERE id = $1::uuid
                RETURNING
                    id, customer_id, restaurant_id, rider_id, status, payment_status,
                    total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                    batch_group_id, batch_stops
                """,
                order_id,
                typed_target,
            )
            await conn.execute(
                """
                INSERT INTO jobs (kind, order_id, run_at, priority, attempts)
                VALUES ('dispatch', $1::uuid, now(), 0, 0)
                ON CONFLICT (kind, order_id) DO UPDATE
                SET run_at = LEAST(jobs.run_at, EXCLUDED.run_at)
                """,
                order_id,
            )
        else:
            updated = await conn.fetchrow(
                """
                UPDATE orders
                SET status = $2, updated_at = now()
                WHERE id = $1::uuid
                RETURNING
                    id, customer_id, restaurant_id, rider_id, status, payment_status,
                    total, items, drop_lat, drop_lng, created_at, ready_at, promised_at, updated_at,
                    batch_group_id, batch_stops
                """,
                order_id,
                typed_target,
            )

        await conn.execute(
            """
            INSERT INTO order_events (order_id, from_status, to_status, actor)
            VALUES ($1::uuid, $2, $3, $4)
            """,
            order_id,
            from_status,
            typed_target,
            f"{actor.role}:{actor.actor_id}",
        )

        if typed_target == "CANCELLED":
            live_offer = await conn.fetchrow(
                """
                SELECT id, rider_id FROM offers
                WHERE order_id = $1::uuid AND status IN ('PENDING', 'ACCEPTED')
                FOR UPDATE
                """,
                order_id,
            )
            if live_offer is not None:
                await conn.execute(
                    "UPDATE offers SET status = 'CANCELLED' WHERE id = $1::uuid",
                    live_offer["id"],
                )
                await conn.execute(
                    "UPDATE riders SET load = load - 1 WHERE id = $1::uuid",
                    live_offer["rider_id"],
                )
            elif row["rider_id"] is not None:
                await conn.execute(
                    "UPDATE riders SET load = load - 1 WHERE id = $1::uuid",
                    row["rider_id"],
                )
            if locked_job_id is not None:
                await conn.execute("DELETE FROM jobs WHERE id = $1", locked_job_id)

        elif typed_target == "DELIVERED" and row["rider_id"] is not None:
            await conn.execute(
                "UPDATE riders SET load = load - 1 WHERE id = $1::uuid",
                row["rider_id"],
            )

        assert updated is not None
        snapshot = await fetch_order_event_snapshot(conn, order_id)
        order_record = _row_to_order(updated)
        return OrderRecord(
            id=order_record.id,
            customer_id=order_record.customer_id,
            restaurant_id=order_record.restaurant_id,
            rider_id=order_record.rider_id,
            status=order_record.status,
            payment_status=order_record.payment_status,
            total=order_record.total,
            items=order_record.items,
            drop_lat=order_record.drop_lat,
            drop_lng=order_record.drop_lng,
            created_at=order_record.created_at,
            ready_at=order_record.ready_at,
            promised_at=order_record.promised_at,
            updated_at=order_record.updated_at,
            batch_group_id=order_record.batch_group_id,
            batch_stops=order_record.batch_stops,
            tracking_snapshot=snapshot,
        )

    return await run_with_tx_retry(pool, _op)
