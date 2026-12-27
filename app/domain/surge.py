"""Surge state detection and load-aware candidate ordering."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import asyncpg
from redis.asyncio import Redis

from app.config import Settings
from app.domain.locations import get_online_rider_ids


@dataclass(frozen=True)
class SurgeState:
    """Current demand-to-supply surge evaluation."""

    enabled: bool
    active: bool
    waiting_ready_orders: int
    free_rider_slots: int
    ratio: float | None
    threshold: float
    effective_radius_km: float

    def to_dict(self) -> dict[str, object]:
        return {
            "enabled": self.enabled,
            "active": self.active,
            "waiting_ready_orders": self.waiting_ready_orders,
            "free_rider_slots": self.free_rider_slots,
            "ratio": self.ratio,
            "threshold": self.threshold,
            "effective_radius_km": self.effective_radius_km,
        }


def compute_surge_state(
    *,
    waiting_ready_orders: int,
    free_rider_slots: int,
    settings: Settings,
) -> SurgeState:
    """Compute surge flag from waiting READY orders divided by free rider slots."""
    if free_rider_slots > 0:
        ratio: float | None = round(waiting_ready_orders / free_rider_slots, 3)
    elif waiting_ready_orders > 0:
        ratio = None
    else:
        ratio = 0.0

    is_over_threshold = (waiting_ready_orders > 0 and free_rider_slots == 0) or (
        free_rider_slots > 0
        and (waiting_ready_orders / free_rider_slots) >= settings.surge_ratio_threshold
    )
    active = settings.surge_enabled and is_over_threshold
    radius = (
        round(settings.dispatch_radius_km * settings.surge_radius_multiplier, 3)
        if active
        else settings.dispatch_radius_km
    )
    return SurgeState(
        enabled=settings.surge_enabled,
        active=active,
        waiting_ready_orders=waiting_ready_orders,
        free_rider_slots=free_rider_slots,
        ratio=ratio,
        threshold=settings.surge_ratio_threshold,
        effective_radius_km=radius,
    )


def _valid_uuid_strings(raw_ids: list[str]) -> list[str]:
    valid: list[str] = []
    for raw in raw_ids:
        try:
            uuid.UUID(raw)
        except ValueError:
            continue
        valid.append(raw)
    return valid


async def fetch_free_rider_slots(
    conn: asyncpg.Connection,
    online_rider_ids: list[str],
) -> int:
    """Sum spare (capacity - load) strictly across riders currently online in Redis."""
    valid_ids = _valid_uuid_strings(online_rider_ids)
    if not valid_ids:
        return 0
    return int(
        await conn.fetchval(
            """
            SELECT COALESCE(SUM(capacity - load), 0)
            FROM riders
            WHERE id = ANY($1::uuid[])
            """,
            valid_ids,
        )
        or 0
    )


async def get_surge_state(
    conn: asyncpg.Connection,
    redis: Redis,
    settings: Settings,
) -> SurgeState:
    """Query waiting READY orders and online free rider slots to determine surge state."""
    online_rider_ids = await get_online_rider_ids(
        redis,
        offline_seconds=settings.rider_offline_seconds,
    )
    waiting = int(
        await conn.fetchval(
            "SELECT count(*) FROM orders WHERE status = 'READY' AND rider_id IS NULL"
        )
        or 0
    )
    free_slots = await fetch_free_rider_slots(conn, online_rider_ids)
    return compute_surge_state(
        waiting_ready_orders=waiting,
        free_rider_slots=free_slots,
        settings=settings,
    )


def rank_surge_candidates(
    candidates: list[tuple[str, float, int]],
    *,
    near_tie_km: float,
) -> list[str]:
    """Order (rider_id, distance_km, load) preferring less-loaded riders near the closest one."""
    if not candidates:
        return []
    min_dist = min(dist for _rid, dist, _load in candidates)
    tie_band = [item for item in candidates if item[1] <= min_dist + near_tie_km]
    rest = [item for item in candidates if item[1] > min_dist + near_tie_km]
    tie_band.sort(key=lambda item: (item[2], item[1]))
    rest.sort(key=lambda item: (item[1], item[2]))
    return [item[0] for item in tie_band] + [item[0] for item in rest]
