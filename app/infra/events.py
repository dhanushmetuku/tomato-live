"""Best-effort post-commit Redis pub/sub event publishers."""

from __future__ import annotations

import json
import logging

import asyncpg
from redis.asyncio import Redis

from app.domain.locations import order_channel
from app.domain.orders import OrderEventSnapshot
from app.domain.tracking import build_tracking_context, load_tracking_context

logger = logging.getLogger(__name__)


async def publish_order_status_event(
    pool: asyncpg.Pool | None,
    redis: Redis,
    *,
    order_id: str,
    avg_speed_kmh: float,
    snapshot: OrderEventSnapshot | None = None,
) -> None:
    """Publish status and eta events to order:{id} without a second DB acquire when snapshotted."""
    try:
        if snapshot is not None:
            ctx = await build_tracking_context(snapshot, redis, avg_speed_kmh=avg_speed_kmh)
        else:
            if pool is None:
                raise ValueError("Either snapshot or pool is required to publish order status")
            ctx = await load_tracking_context(
                pool,
                redis,
                order_id=order_id,
                avg_speed_kmh=avg_speed_kmh,
            )
        # SSE subscribers emit both status and eta from this single status notification.
        await redis.publish(order_channel(order_id), json.dumps(ctx.to_snapshot_payload("status")))
    except Exception:
        logger.warning(
            "Failed to publish order status event; periodic SSE snapshot will recover",
            extra={"order_id": order_id},
            exc_info=True,
        )
