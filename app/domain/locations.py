"""Rider location ingestion, online filtering, pub/sub fan-out, and Redis GEO helpers."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

import asyncpg
from redis.asyncio import Redis

from app.errors import AppError
from app.infra.db import acquire_connection
from app.logging_config import rider_id_var

logger = logging.getLogger(__name__)

RIDERS_GEO_KEY = "riders:geo"
RIDERS_SEEN_KEY = "riders:seen"
RIDERS_SILENT_FLAGGED_KEY = "riders:silent_flagged"
# Redis GEOADD uses Web Mercator projection and rejects latitudes outside this range.
MAX_GEO_LATITUDE = 85.05112878
_SWEEP_BATCH_SIZE = 500

# Atomic Lua script prevents deleting a rider who pings between ZRANGEBYSCORE and ZREM.
_EVICT_STALE_RIDERS_LUA = """
local stale = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #stale > 0 then
    redis.call('ZREM', KEYS[1], unpack(stale))
    redis.call('ZREM', KEYS[2], unpack(stale))
end
return stale
"""


def rider_orders_key(rider_id: str) -> str:
    """Redis set key holding active order IDs assigned to a rider."""
    return f"rider:{rider_id}:orders"


def order_channel(order_id: str) -> str:
    """Redis pub/sub channel for realtime order updates."""
    return f"order:{order_id}"


@dataclass(frozen=True)
class LocationUpdateResult:
    """Result returned after recording a rider GPS ping in Redis."""

    rider_id: str
    lat: float
    lng: float
    recorded_at: datetime
    online: bool
    published_orders: int


@dataclass(frozen=True)
class NearbyRider:
    """Online candidate rider returned by Redis GEO search."""

    rider_id: str
    distance_km: float
    last_seen: float


async def record_rider_location(
    redis: Redis,
    *,
    rider_id: str,
    lat: float,
    lng: float,
    now_unix: float | None = None,
) -> LocationUpdateResult:
    """Store a rider ping in Redis only (no Postgres) and publish to active order channels."""
    if abs(lat) > MAX_GEO_LATITUDE:
        raise AppError(
            400,
            "VALIDATION_ERROR",
            f"lat must be between -{MAX_GEO_LATITUDE} and {MAX_GEO_LATITUDE}",
        )

    rider_id_var.set(rider_id)
    ts = time.time() if now_unix is None else now_unix
    recorded_at = datetime.fromtimestamp(ts, tz=UTC)

    # Redis GEO expects (longitude, latitude, member).
    async with redis.pipeline(transaction=False) as pipe:
        pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
        pipe.zadd(RIDERS_SEEN_KEY, {rider_id: ts})
        pipe.smembers(rider_orders_key(rider_id))
        results = await pipe.execute()

    raw_order_ids = results[2] or set()
    active_order_ids = sorted(str(oid) for oid in raw_order_ids)

    if active_order_ids:
        iso_at = recorded_at.isoformat()
        async with redis.pipeline(transaction=False) as pipe:
            for order_id in active_order_ids:
                payload = json.dumps(
                    {
                        "event": "location",
                        "order_id": order_id,
                        "rider_id": rider_id,
                        "lat": lat,
                        "lng": lng,
                        "at": iso_at,
                    }
                )
                pipe.publish(order_channel(order_id), payload)
            await pipe.execute()

    return LocationUpdateResult(
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        recorded_at=recorded_at,
        online=True,
        published_orders=len(active_order_ids),
    )


async def get_online_rider_ids(
    redis: Redis,
    *,
    offline_seconds: int,
    now_unix: float | None = None,
) -> list[str]:
    """Return rider IDs seen within offline_seconds from Redis."""
    now = time.time() if now_unix is None else now_unix
    cutoff = now - offline_seconds
    raw = await cast(
        Awaitable[list[str]],
        redis.zrangebyscore(RIDERS_SEEN_KEY, cutoff, "+inf"),
    )
    return [str(rid) for rid in raw]


async def find_nearby_online_riders(
    redis: Redis,
    *,
    lat: float,
    lng: float,
    radius_km: float,
    offline_seconds: int,
    count: int = 50,
    now_unix: float | None = None,
) -> list[NearbyRider]:
    """Query Redis GEO nearest first and filter out riders silent longer than offline_seconds."""
    now = time.time() if now_unix is None else now_unix
    cutoff = now - offline_seconds

    raw_matches = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
    )
    if not raw_matches:
        return []

    candidates = [(str(member), float(dist)) for member, dist in raw_matches]
    candidate_ids = [cid for cid, _ in candidates]
    scores = await redis.zmscore(RIDERS_SEEN_KEY, candidate_ids)

    online: list[NearbyRider] = []
    for (rider_id, distance_km), score in zip(candidates, scores, strict=True):
        if score is None:
            continue
        last_seen = float(score)
        if last_seen >= cutoff:
            online.append(
                NearbyRider(
                    rider_id=rider_id,
                    distance_km=distance_km,
                    last_seen=last_seen,
                )
            )
    return online


async def sweep_stale_riders(
    redis: Redis,
    *,
    offline_seconds: int,
    now_unix: float | None = None,
) -> list[str]:
    """Atomically remove riders silent for longer than offline_seconds from geo and seen keys."""
    now = time.time() if now_unix is None else now_unix
    cutoff = f"({now - offline_seconds}"
    removed_all: list[str] = []

    while True:
        batch = await cast(
            Awaitable[list[str]],
            redis.eval(
                _EVICT_STALE_RIDERS_LUA,
                2,
                RIDERS_SEEN_KEY,
                RIDERS_GEO_KEY,
                cutoff,
                str(_SWEEP_BATCH_SIZE),
            ),
        )
        if not batch:
            break
        removed_all.extend(str(rid) for rid in batch)
        if len(batch) < _SWEEP_BATCH_SIZE:
            break

    if removed_all:
        logger.info("Evicted stale riders", extra={"count": len(removed_all)})
    return removed_all


async def add_order_to_rider_set(redis: Redis, *, rider_id: str, order_id: str) -> None:
    """Best-effort post-commit SADD; worker drift rebuild heals missed updates."""
    try:
        await cast(Awaitable[int], redis.sadd(rider_orders_key(rider_id), order_id))
    except Exception:
        logger.warning(
            "Failed to add order to rider Redis set; worker will reconcile",
            extra={"rider_id": rider_id, "order_id": order_id},
            exc_info=True,
        )


async def remove_order_from_rider_set(redis: Redis, *, rider_id: str, order_id: str) -> None:
    """Best-effort post-commit SREM; worker drift rebuild heals missed updates."""
    try:
        await cast(Awaitable[int], redis.srem(rider_orders_key(rider_id), order_id))
    except Exception:
        logger.warning(
            "Failed to remove order from rider Redis set; worker will reconcile",
            extra={"rider_id": rider_id, "order_id": order_id},
            exc_info=True,
        )


async def flag_silent_active_riders(
    pool: asyncpg.Pool,
    redis: Redis,
    *,
    offline_seconds: int,
    now_unix: float | None = None,
    warned_pairs: set[tuple[str, str]] | None = None,
) -> set[str]:
    """Flag riders holding active orders while silent; log warnings once per transition."""
    now = time.time() if now_unix is None else now_unix
    cutoff = now - offline_seconds

    async with acquire_connection(pool) as conn:
        rows = await conn.fetch(
            """
            SELECT id, rider_id
            FROM orders
            WHERE rider_id IS NOT NULL
              AND status IN ('READY', 'PICKED_UP')
            """
        )

    rider_ids = sorted({str(row["rider_id"]) for row in rows})
    flagged: set[str] = set()
    if rider_ids:
        scores = await redis.zmscore(RIDERS_SEEN_KEY, rider_ids)
        for rid, score in zip(rider_ids, scores, strict=True):
            if score is None or float(score) < cutoff:
                flagged.add(rid)

    prev_flagged = {rid for rid, _oid in warned_pairs} if warned_pairs is not None else None
    if prev_flagged is None or flagged != prev_flagged:
        async with redis.pipeline(transaction=True) as pipe:
            pipe.delete(RIDERS_SILENT_FLAGGED_KEY)
            if flagged:
                pipe.sadd(RIDERS_SILENT_FLAGGED_KEY, *sorted(flagged))
            await pipe.execute()

    current_pairs: set[tuple[str, str]] = {
        (str(row["rider_id"]), str(row["id"])) for row in rows if str(row["rider_id"]) in flagged
    }
    if warned_pairs is not None:
        to_warn = sorted(current_pairs - warned_pairs)
        warned_pairs.clear()
        warned_pairs.update(current_pairs)
    else:
        to_warn = sorted(current_pairs)

    for rid, oid in to_warn:
        logger.warning(
            "Silent rider holds active order",
            extra={"rider_id": rid, "order_id": oid},
        )
    return flagged


async def rebuild_rider_order_sets(pool: asyncpg.Pool, redis: Redis) -> int:
    """Reconcile Redis rider:{id}:orders sets with active assigned orders in PostgreSQL."""
    async with acquire_connection(pool) as conn:
        rows = await conn.fetch(
            """
            SELECT rider_id, id
            FROM orders
            WHERE rider_id IS NOT NULL
              AND status NOT IN ('DELIVERED', 'CANCELLED')
            """
        )

    expected: dict[str, set[str]] = {}
    for row in rows:
        rid = str(row["rider_id"])
        expected.setdefault(rid, set()).add(str(row["id"]))

    existing_rider_ids: set[str] = set()
    async for key in redis.scan_iter(match="rider:*:orders", count=200):
        parts = str(key).split(":")
        if len(parts) == 3 and parts[0] == "rider" and parts[2] == "orders":
            existing_rider_ids.add(parts[1])

    all_riders = expected.keys() | existing_rider_ids
    repaired = 0
    for rid in all_riders:
        key = rider_orders_key(rid)
        target_orders = expected.get(rid, set())
        raw_current = await cast(Awaitable[set[str]], redis.smembers(key))
        current_orders = {str(oid) for oid in raw_current}
        if current_orders == target_orders:
            continue
        async with redis.pipeline(transaction=True) as pipe:
            pipe.delete(key)
            if target_orders:
                pipe.sadd(key, *sorted(target_orders))
            await pipe.execute()
        repaired += 1

    if repaired:
        logger.info("Rebuilt drifted rider order sets", extra={"repaired": repaired})
    return repaired
