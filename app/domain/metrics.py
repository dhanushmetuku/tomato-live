"""Operational metrics queried from PostgreSQL and Redis for GET /api/admin/metrics."""

from __future__ import annotations

import time
from collections.abc import Awaitable
from typing import cast

import asyncpg
from redis.asyncio import Redis

from app.config import Settings
from app.domain.locations import RIDERS_SEEN_KEY, RIDERS_SILENT_FLAGGED_KEY
from app.domain.surge import compute_surge_state
from app.infra.db import acquire_connection


async def collect_admin_metrics(
    pool: asyncpg.Pool,
    redis: Redis,
    *,
    settings: Settings,
) -> dict[str, object]:
    """Gather dispatch queue depth, offer counts, online riders, surge state, and order counts."""
    async with acquire_connection(pool) as conn:
        queue_depth = int(
            await conn.fetchval("SELECT count(*) FROM jobs WHERE kind = 'dispatch'") or 0
        )
        waiting_ready_orders = int(
            await conn.fetchval(
                "SELECT count(*) FROM orders WHERE status = 'READY' AND rider_id IS NULL"
            )
            or 0
        )
        oldest_wait = await conn.fetchval(
            """
            SELECT EXTRACT(EPOCH FROM (now() - min(ready_at)))
            FROM orders
            WHERE status = 'READY' AND rider_id IS NULL AND ready_at IS NOT NULL
            """
        )
        offer_rows = await conn.fetch(
            """
            SELECT
                status,
                count(*) AS cnt
            FROM offers
            WHERE status IN ('ACCEPTED', 'EXPIRED')
               OR (status = 'PENDING' AND expires_at > now())
            GROUP BY status
            """
        )
        rider_stats = await conn.fetchrow(
            """
            SELECT
                count(*) AS total_riders,
                COALESCE(SUM(capacity - load), 0) AS free_rider_slots
            FROM riders
            """
        )
        status_rows = await conn.fetch("SELECT status, count(*) AS cnt FROM orders GROUP BY status")

    cutoff = time.time() - settings.rider_offline_seconds
    online_riders = int(await cast(Awaitable[int], redis.zcount(RIDERS_SEEN_KEY, cutoff, "+inf")))
    silent_flagged_riders = int(await cast(Awaitable[int], redis.scard(RIDERS_SILENT_FLAGGED_KEY)))

    offer_counts = {str(row["status"]): int(row["cnt"]) for row in offer_rows}
    orders_by_status = {str(row["status"]): int(row["cnt"]) for row in status_rows}
    free_rider_slots = int(rider_stats["free_rider_slots"]) if rider_stats is not None else 0
    surge = compute_surge_state(
        waiting_ready_orders=waiting_ready_orders,
        free_rider_slots=free_rider_slots,
        settings=settings,
    )

    return {
        "queue_depth": queue_depth,
        "oldest_waiting_order_seconds": (
            round(max(0.0, float(oldest_wait)), 2) if oldest_wait is not None else None
        ),
        "offers_pending": offer_counts.get("PENDING", 0),
        "offers_accepted": offer_counts.get("ACCEPTED", 0),
        "offers_expired": offer_counts.get("EXPIRED", 0),
        "online_riders": online_riders,
        "silent_flagged_riders": silent_flagged_riders,
        "total_riders": int(rider_stats["total_riders"]) if rider_stats is not None else 0,
        "free_rider_slots": free_rider_slots,
        "orders_by_status": orders_by_status,
        "surge": surge.to_dict(),
    }
