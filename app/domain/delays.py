"""Deterministic delay reason classification for support answers and ops reporting."""

from __future__ import annotations

from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, cast

import asyncpg
from redis.asyncio import Redis

from app.domain.eta import compute_eta
from app.domain.locations import RIDERS_GEO_KEY, RIDERS_SILENT_FLAGGED_KEY
from app.domain.orders import OrderStatus, PaymentStatus
from app.infra.db import acquire_connection

DelayReason = Literal[
    "PAYMENT_PENDING",
    "RESTAURANT_NOT_ACCEPTED",
    "RESTAURANT_PREP",
    "NO_RIDER_AVAILABLE",
    "AWAITING_RIDER_ACCEPT",
    "RIDER_TO_RESTAURANT",
    "IN_TRANSIT_DELAYED",
    "ON_TIME",
    "DELIVERED",
    "CANCELLED",
]

ALL_DELAY_REASONS: tuple[DelayReason, ...] = (
    "PAYMENT_PENDING",
    "RESTAURANT_NOT_ACCEPTED",
    "RESTAURANT_PREP",
    "NO_RIDER_AVAILABLE",
    "AWAITING_RIDER_ACCEPT",
    "RIDER_TO_RESTAURANT",
    "IN_TRANSIT_DELAYED",
    "ON_TIME",
    "DELIVERED",
    "CANCELLED",
)

_READY_PICKUP_GRACE_SECONDS = 300.0


@dataclass(frozen=True)
class OrderDelayReport:
    """Computed ops delay snapshot for one order."""

    order_id: str
    status: OrderStatus
    delay_reason: DelayReason
    eta_seconds: int | None
    rider_silent: bool
    promised_at: datetime | None


def classify_delay_reason(
    *,
    status: OrderStatus,
    payment_status: PaymentStatus,
    rider_id: str | None,
    has_pending_offer: bool,
    prep_minutes: int,
    created_at: datetime,
    accepted_at: datetime | None,
    ready_at: datetime | None,
    promised_at: datetime | None,
    eta_seconds: int | None,
    rider_silent: bool = False,
    now: datetime | None = None,
) -> DelayReason:
    """Classify an order into exactly one canonical delay reason."""
    current = datetime.now(UTC) if now is None else now

    if status == "DELIVERED":
        return "DELIVERED"
    if status == "CANCELLED":
        return "CANCELLED"

    if status == "PLACED":
        if payment_status != "SUCCEEDED":
            return "PAYMENT_PENDING"
        return "RESTAURANT_NOT_ACCEPTED"

    is_projected_late = (
        promised_at is not None
        and eta_seconds is not None
        and (current + timedelta(seconds=eta_seconds)) > promised_at
    )

    if status == "ACCEPTED":
        anchor = accepted_at or created_at
        elapsed_prep = (current - anchor).total_seconds()
        if elapsed_prep > max(0, prep_minutes) * 60 or is_projected_late:
            return "RESTAURANT_PREP"
        return "ON_TIME"

    if status == "READY":
        if rider_id is None:
            return "AWAITING_RIDER_ACCEPT" if has_pending_offer else "NO_RIDER_AVAILABLE"
        waiting_pickup = (current - (ready_at or created_at)).total_seconds()
        if rider_silent or is_projected_late or waiting_pickup > _READY_PICKUP_GRACE_SECONDS:
            return "RIDER_TO_RESTAURANT"
        return "ON_TIME"

    # PICKED_UP
    if rider_silent or is_projected_late:
        return "IN_TRANSIT_DELAYED"
    return "ON_TIME"


async def list_delays_for_ops(
    pool: asyncpg.Pool,
    redis: Redis,
    *,
    avg_speed_kmh: float,
) -> dict[str, object]:
    """Return counts and order lists grouped by canonical delay reason for ops."""
    async with acquire_connection(pool) as conn:
        rows = await conn.fetch(
            """
            SELECT
                o.id,
                o.status,
                o.payment_status,
                o.rider_id,
                o.drop_lat,
                o.drop_lng,
                o.created_at,
                o.ready_at,
                o.promised_at,
                r.lat AS rest_lat,
                r.lng AS rest_lng,
                r.prep_minutes,
                (
                    SELECT oe.at
                    FROM order_events oe
                    WHERE oe.order_id = o.id AND oe.to_status = 'ACCEPTED'
                    ORDER BY oe.at ASC, oe.id ASC
                    LIMIT 1
                ) AS accepted_at,
                EXISTS (
                    SELECT 1
                    FROM offers off
                    WHERE off.order_id = o.id
                      AND off.status = 'PENDING'
                      AND off.expires_at > now()
                ) AS has_pending_offer
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            ORDER BY o.created_at ASC
            """
        )

    silent_riders_raw = await cast(
        Awaitable[set[str]],
        redis.smembers(RIDERS_SILENT_FLAGGED_KEY),
    )
    silent_riders = {str(rid) for rid in silent_riders_raw}

    rider_ids = sorted({str(row["rider_id"]) for row in rows if row["rider_id"] is not None})
    rider_coords: dict[str, tuple[float, float]] = {}
    if rider_ids:
        positions = await redis.geopos(RIDERS_GEO_KEY, *rider_ids)
        for rid, pos in zip(rider_ids, positions, strict=True):
            if pos is not None:
                lng, lat = pos
                rider_coords[rid] = (float(lat), float(lng))

    counts: dict[str, int] = {reason: 0 for reason in ALL_DELAY_REASONS}
    orders_by_reason: dict[str, list[dict[str, object]]] = {
        reason: [] for reason in ALL_DELAY_REASONS
    }
    now = datetime.now(UTC)

    for row in rows:
        status = cast(OrderStatus, row["status"])
        payment_status = cast(PaymentStatus, row["payment_status"])
        rider_id = str(row["rider_id"]) if row["rider_id"] is not None else None
        coords = rider_coords.get(rider_id) if rider_id is not None else None
        eta = compute_eta(
            status=status,
            rest_lat=float(row["rest_lat"]),
            rest_lng=float(row["rest_lng"]),
            drop_lat=float(row["drop_lat"]),
            drop_lng=float(row["drop_lng"]),
            prep_minutes=int(row["prep_minutes"]),
            rider_id=rider_id,
            rider_lat=coords[0] if coords is not None else None,
            rider_lng=coords[1] if coords is not None else None,
            created_at=row["created_at"],
            accepted_at=row["accepted_at"],
            avg_speed_kmh=avg_speed_kmh,
            now=now,
        )
        rider_silent = rider_id is not None and rider_id in silent_riders
        reason = classify_delay_reason(
            status=status,
            payment_status=payment_status,
            rider_id=rider_id,
            has_pending_offer=bool(row["has_pending_offer"]),
            prep_minutes=int(row["prep_minutes"]),
            created_at=row["created_at"],
            accepted_at=row["accepted_at"],
            ready_at=row["ready_at"],
            promised_at=row["promised_at"],
            eta_seconds=eta.eta_seconds,
            rider_silent=rider_silent,
            now=now,
        )
        counts[reason] += 1
        orders_by_reason[reason].append(
            {
                "order_id": str(row["id"]),
                "status": status,
                "eta_seconds": eta.eta_seconds,
                "rider_silent": rider_silent,
                "promised_at": (
                    row["promised_at"].isoformat() if row["promised_at"] is not None else None
                ),
            }
        )

    return {"counts": counts, "orders_by_reason": orders_by_reason}
