"""Order tracking snapshots and SSE event stream formatting."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

import asyncpg
from fastapi import Request
from redis.asyncio import Redis

from app.domain.eta import EtaResult, compute_eta
from app.domain.locations import RIDERS_GEO_KEY, order_channel
from app.domain.orders import OrderStatus, PaymentStatus
from app.errors import AppError
from app.infra.security import TokenClaims

TERMINAL_STATUSES: frozenset[str] = frozenset({"DELIVERED", "CANCELLED"})


@dataclass(frozen=True)
class TrackingContext:
    """Lightweight order/restaurant metadata cached in memory while an SSE stream is open."""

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
    rider_lat: float | None
    rider_lng: float | None
    eta: EtaResult
    batch_stops: list[dict[str, Any]] | None = None

    def to_snapshot_payload(self, event_name: str = "snapshot") -> dict[str, Any]:
        """Serialize a snapshot/status event including order_id and status."""
        rider_loc = (
            {"lat": self.rider_lat, "lng": self.rider_lng}
            if self.rider_lat is not None and self.rider_lng is not None
            else None
        )
        return {
            "event": event_name,
            "order_id": self.order_id,
            "status": self.status,
            "payment_status": self.payment_status,
            "rider_id": self.rider_id,
            "rider_location": rider_loc,
            "eta_seconds": self.eta.eta_seconds,
            "excludes_assignment": self.eta.excludes_assignment,
            "eta_note": self.eta.note,
            "at": datetime.now(UTC).isoformat(),
        }

    def to_eta_payload(self, eta: EtaResult | None = None) -> dict[str, Any]:
        """Serialize an eta event including order_id and status."""
        chosen = self.eta if eta is None else eta
        return {
            "event": "eta",
            "order_id": self.order_id,
            "status": self.status,
            "eta_seconds": chosen.eta_seconds,
            "excludes_assignment": chosen.excludes_assignment,
            "eta_note": chosen.note,
            "at": datetime.now(UTC).isoformat(),
        }


def format_sse(event_name: str, payload: dict[str, Any]) -> str:
    """Format a Server-Sent Events frame."""
    return f"event: {event_name}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def load_tracking_context(
    pool: asyncpg.Pool,
    redis: Redis,
    *,
    order_id: str,
    avg_speed_kmh: float,
    actor: TokenClaims | None = None,
) -> TrackingContext:
    """Read order state briefly from Postgres and rider coords from Redis (releases conn)."""
    async with pool.acquire() as conn:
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
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    customer_id = str(row["customer_id"])
    if actor is not None and not (
        actor.role == "admin" or (actor.role == "customer" and actor.actor_id == customer_id)
    ):
        raise AppError(403, "FORBIDDEN", "Not authorized to track this order")

    rider_id = str(row["rider_id"]) if row["rider_id"] is not None else None
    rider_lat: float | None = None
    rider_lng: float | None = None

    if rider_id is not None:
        pos = await redis.geopos(RIDERS_GEO_KEY, rider_id)
        if pos and pos[0] is not None:
            stored_lng, stored_lat = pos[0]
            rider_lat = float(stored_lat)
            rider_lng = float(stored_lng)

    status = cast(OrderStatus, row["status"])
    payment_status = cast(PaymentStatus, row["payment_status"])
    rest_lat = float(row["rest_lat"])
    rest_lng = float(row["rest_lng"])
    drop_lat = float(row["drop_lat"])
    drop_lng = float(row["drop_lng"])
    prep_minutes = int(row["prep_minutes"])
    created_at: datetime = row["created_at"]
    accepted_at: datetime | None = row["accepted_at"]
    raw_stops = row["batch_stops"]
    batch_stops: list[dict[str, Any]] | None = (
        json.loads(raw_stops)
        if isinstance(raw_stops, str)
        else (list(raw_stops) if raw_stops is not None else None)
    )

    eta = compute_eta(
        status=status,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        drop_lat=drop_lat,
        drop_lng=drop_lng,
        prep_minutes=prep_minutes,
        rider_id=rider_id,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        created_at=created_at,
        accepted_at=accepted_at,
        avg_speed_kmh=avg_speed_kmh,
        order_id=str(row["id"]),
        batch_stops=batch_stops,
    )

    return TrackingContext(
        order_id=str(row["id"]),
        customer_id=customer_id,
        status=status,
        payment_status=payment_status,
        rider_id=rider_id,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        prep_minutes=prep_minutes,
        drop_lat=drop_lat,
        drop_lng=drop_lng,
        created_at=created_at,
        accepted_at=accepted_at,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        eta=eta,
        batch_stops=batch_stops,
    )


async def stream_order_tracking(
    *,
    request: Request,
    pool: asyncpg.Pool,
    redis: Redis,
    order_id: str,
    avg_speed_kmh: float,
    snapshot_interval_seconds: float = 10.0,
    heartbeat_interval_seconds: float = 15.0,
) -> AsyncIterator[str]:
    """Subscribe to Redis first, emit initial snapshot, stream events without holding a DB conn."""
    pubsub = redis.pubsub()
    channel = order_channel(order_id)
    await pubsub.subscribe(channel)
    try:
        # Consume subscribe ack so any subsequent event is buffered before loading snapshot.
        await pubsub.get_message(ignore_subscribe_messages=False, timeout=2.0)

        ctx = await load_tracking_context(
            pool,
            redis,
            order_id=order_id,
            avg_speed_kmh=avg_speed_kmh,
        )
        yield format_sse("snapshot", ctx.to_snapshot_payload("snapshot"))
        if ctx.status in TERMINAL_STATUSES:
            return

        last_snapshot = time.monotonic()
        last_heartbeat = last_snapshot

        while True:
            if await request.is_disconnected():
                return

            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            now_mono = time.monotonic()

            if message is not None and message.get("type") == "message":
                try:
                    raw_event = json.loads(message["data"])
                except (TypeError, ValueError):
                    raw_event = None

                if isinstance(raw_event, dict):
                    event_type = raw_event.get("event")
                    if event_type == "location":
                        raw_lat = raw_event.get("lat")
                        raw_lng = raw_event.get("lng")
                        if (
                            not isinstance(raw_lat, bool)
                            and not isinstance(raw_lng, bool)
                            and isinstance(raw_lat, int | float)
                            and isinstance(raw_lng, int | float)
                        ):
                            lat = float(raw_lat)
                            lng = float(raw_lng)
                            raw_rider = raw_event.get("rider_id")
                            event_rider_id = (
                                str(raw_rider) if raw_rider is not None else ctx.rider_id
                            )
                            location_payload = {
                                "event": "location",
                                "order_id": ctx.order_id,
                                "status": ctx.status,
                                "rider_id": event_rider_id,
                                "lat": lat,
                                "lng": lng,
                                "at": raw_event.get("at") or datetime.now(UTC).isoformat(),
                            }
                            yield format_sse("location", location_payload)

                            new_eta = compute_eta(
                                status=ctx.status,
                                rest_lat=ctx.rest_lat,
                                rest_lng=ctx.rest_lng,
                                drop_lat=ctx.drop_lat,
                                drop_lng=ctx.drop_lng,
                                prep_minutes=ctx.prep_minutes,
                                rider_id=ctx.rider_id or event_rider_id,
                                rider_lat=lat,
                                rider_lng=lng,
                                created_at=ctx.created_at,
                                accepted_at=ctx.accepted_at,
                                avg_speed_kmh=avg_speed_kmh,
                                order_id=ctx.order_id,
                                batch_stops=ctx.batch_stops,
                            )
                            yield format_sse("eta", ctx.to_eta_payload(new_eta))
                    elif event_type == "status":
                        ctx = await load_tracking_context(
                            pool,
                            redis,
                            order_id=order_id,
                            avg_speed_kmh=avg_speed_kmh,
                        )
                        yield format_sse("status", ctx.to_snapshot_payload("status"))
                        yield format_sse("eta", ctx.to_eta_payload())
                        last_snapshot = now_mono
                        if ctx.status in TERMINAL_STATUSES:
                            return
                    elif event_type == "eta":
                        eta_payload = {
                            **raw_event,
                            "order_id": ctx.order_id,
                            "status": ctx.status,
                        }
                        yield format_sse("eta", eta_payload)

            if now_mono - last_snapshot >= snapshot_interval_seconds:
                ctx = await load_tracking_context(
                    pool,
                    redis,
                    order_id=order_id,
                    avg_speed_kmh=avg_speed_kmh,
                )
                yield format_sse("snapshot", ctx.to_snapshot_payload("snapshot"))
                last_snapshot = now_mono
                if ctx.status in TERMINAL_STATUSES:
                    return

            if now_mono - last_heartbeat >= heartbeat_interval_seconds:
                yield ": heartbeat\n\n"
                last_heartbeat = now_mono

            await asyncio.sleep(0)
    finally:
        await pubsub.aclose()
