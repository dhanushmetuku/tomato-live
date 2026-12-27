"""Async dispatch worker logic with surge-aware assignment and 2-order route batching."""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import asyncpg
from redis.asyncio import Redis

from app.config import Settings
from app.domain.batching import OrderRoutePoints, evaluate_batch_plan
from app.domain.locations import RIDERS_GEO_KEY, find_nearby_online_riders
from app.domain.orders import OrderEventSnapshot, fetch_order_event_snapshot
from app.domain.surge import SurgeState, get_surge_state, rank_surge_candidates
from app.errors import AppError
from app.infra.db import acquire_connection, run_with_tx_retry
from app.logging_config import offer_id_var, order_id_var, rider_id_var

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class OfferItem:
    """Pending, unexpired offer visible to a rider."""

    offer_id: str
    order_id: str


@dataclass(frozen=True)
class AcceptedOffer:
    """Confirmed assignment returned by offer accept."""

    offer_id: str
    order_id: str
    rider_id: str
    tracking_snapshot: OrderEventSnapshot | None = None


async def list_pending_offers(pool: asyncpg.Pool, *, rider_id: str) -> list[OfferItem]:
    """Return only PENDING and unexpired offers for the given rider."""
    async with acquire_connection(pool) as conn:
        rows = await conn.fetch(
            """
            SELECT id, order_id
            FROM offers
            WHERE rider_id = $1::uuid
              AND status = 'PENDING'
              AND expires_at > now()
            ORDER BY created_at ASC, id ASC
            """,
            rider_id,
        )
    return [OfferItem(offer_id=str(row["id"]), order_id=str(row["order_id"])) for row in rows]


async def _attach_batch_stops_if_applicable(
    conn: asyncpg.Connection,
    *,
    rider_id: str,
    accepted_order: asyncpg.Record,
    redis: Redis | None,
    settings: Settings,
) -> None:
    """Persist batch_group_id and stop sequence on both orders when accepting a 2nd READY order."""
    existing = await conn.fetchrow(
        """
        SELECT
            o.id, o.drop_lat, o.drop_lng,
            r.lat AS rest_lat, r.lng AS rest_lng
        FROM orders o
        JOIN restaurants r ON r.id = o.restaurant_id
        WHERE o.rider_id = $1::uuid
          AND o.status = 'READY'
          AND o.id != $2::uuid
        ORDER BY o.ready_at ASC NULLS LAST, o.created_at ASC
        LIMIT 1
        FOR UPDATE OF o
        """,
        rider_id,
        accepted_order["id"],
    )
    if existing is None:
        return

    rider_lat = float(existing["rest_lat"])
    rider_lng = float(existing["rest_lng"])
    if redis is not None:
        pos = await redis.geopos(RIDERS_GEO_KEY, rider_id)
        if pos and pos[0] is not None:
            stored_lng, stored_lat = pos[0]
            rider_lat = float(stored_lat)
            rider_lng = float(stored_lng)

    order_a = OrderRoutePoints(
        order_id=str(existing["id"]),
        rest_lat=float(existing["rest_lat"]),
        rest_lng=float(existing["rest_lng"]),
        drop_lat=float(existing["drop_lat"]),
        drop_lng=float(existing["drop_lng"]),
    )
    order_b = OrderRoutePoints(
        order_id=str(accepted_order["id"]),
        rest_lat=float(accepted_order["rest_lat"]),
        rest_lng=float(accepted_order["rest_lng"]),
        drop_lat=float(accepted_order["drop_lat"]),
        drop_lng=float(accepted_order["drop_lng"]),
    )
    plan = evaluate_batch_plan(
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        order_a=order_a,
        order_b=order_b,
        max_restaurant_distance_km=settings.batching_max_restaurant_distance_km,
        max_detour_km=settings.batching_max_detour_km,
    )
    if plan is None:
        return

    group_id = uuid.uuid4()
    stops_json = json.dumps(plan.stops)
    await conn.execute(
        """
        UPDATE orders
        SET batch_group_id = $1::uuid, batch_stops = $2::jsonb, updated_at = now()
        WHERE id = ANY($3::uuid[])
        """,
        group_id,
        stops_json,
        [existing["id"], accepted_order["id"]],
    )


async def accept_offer(
    pool: asyncpg.Pool,
    *,
    rider_id: str,
    offer_id: str,
    redis: Redis | None = None,
    settings: Settings | None = None,
) -> AcceptedOffer:
    """Accept a pending unexpired offer atomically (lock order: order -> offer -> rider)."""
    offer_id_var.set(offer_id)
    rider_id_var.set(rider_id)

    async def _op(conn: asyncpg.Connection) -> AcceptedOffer:
        meta = await conn.fetchrow(
            "SELECT order_id, rider_id FROM offers WHERE id = $1::uuid",
            offer_id,
        )
        if meta is None:
            raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
        if str(meta["rider_id"]) != rider_id:
            raise AppError(403, "FORBIDDEN", "Offer belongs to another rider")

        order_id = str(meta["order_id"])
        order_id_var.set(order_id)

        # Lock order first so accept and expiry/cancel strictly serialize.
        order_row = await conn.fetchrow(
            """
            SELECT
                o.id, o.status, o.rider_id, o.drop_lat, o.drop_lng,
                r.lat AS rest_lat, r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1::uuid
            FOR UPDATE OF o
            """,
            order_id,
        )
        if order_row is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

        updated_offer = await conn.fetchrow(
            """
            UPDATE offers
            SET status = 'ACCEPTED'
            WHERE id = $1::uuid
              AND rider_id = $2::uuid
              AND status = 'PENDING'
              AND expires_at > now()
            RETURNING id, order_id, rider_id
            """,
            offer_id,
            rider_id,
        )

        if updated_offer is None:
            current = await conn.fetchrow(
                """
                SELECT status, (expires_at <= now()) AS is_expired
                FROM offers
                WHERE id = $1::uuid AND rider_id = $2::uuid
                """,
                offer_id,
                rider_id,
            )
            if current is None:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")

            # Idempotent repeat accept by the winning rider does not alter load.
            if (
                current["status"] == "ACCEPTED"
                and order_row["rider_id"] is not None
                and str(order_row["rider_id"]) == rider_id
            ):
                snapshot = await fetch_order_event_snapshot(conn, order_id)
                return AcceptedOffer(
                    offer_id=offer_id,
                    order_id=order_id,
                    rider_id=rider_id,
                    tracking_snapshot=snapshot,
                )

            if current["status"] == "EXPIRED" or (
                current["status"] == "PENDING" and bool(current["is_expired"])
            ):
                raise AppError(409, "OFFER_EXPIRED", "Offer has expired")

            raise AppError(409, "OFFER_UNAVAILABLE", "Offer is no longer available")

        updated_order = await conn.fetchrow(
            """
            UPDATE orders
            SET rider_id = $1::uuid, updated_at = now()
            WHERE id = $2::uuid
              AND rider_id IS NULL
              AND status = 'READY'
            RETURNING id
            """,
            rider_id,
            order_id,
        )
        if updated_order is None:
            # Raising rolls back the offer ACCEPTED update above.
            raise AppError(409, "OFFER_UNAVAILABLE", "Order is no longer available for assignment")

        if settings is not None and settings.batching_enabled:
            await _attach_batch_stops_if_applicable(
                conn,
                rider_id=rider_id,
                accepted_order=order_row,
                redis=redis,
                settings=settings,
            )

        # Load is unchanged on accept because creating the PENDING offer already reserved the slot.
        snapshot = await fetch_order_event_snapshot(conn, order_id)
        return AcceptedOffer(
            offer_id=offer_id,
            order_id=order_id,
            rider_id=rider_id,
            tracking_snapshot=snapshot,
        )

    accepted = await run_with_tx_retry(pool, _op)
    logger.info(
        "offer_accepted",
        extra={
            "order_id": accepted.order_id,
            "offer_id": accepted.offer_id,
            "rider_id": accepted.rider_id,
        },
    )
    return accepted


async def _try_reserve_candidate(
    conn: asyncpg.Connection,
    candidate_ids: list[str],
) -> str | None:
    """Atomically increment load on the first candidate rider with spare capacity."""
    for candidate_id in candidate_ids:
        reserved = await conn.fetchval(
            """
            UPDATE riders
            SET load = load + 1
            WHERE id = $1::uuid AND load < capacity
            RETURNING id
            """,
            candidate_id,
        )
        if reserved is not None:
            return str(reserved)
    return None


async def _try_batch_reserve(
    conn: asyncpg.Connection,
    redis: Redis,
    *,
    fresh_candidates: list[str],
    target_order: OrderRoutePoints,
    settings: Settings,
) -> str | None:
    """Offer a 2nd READY order to a compatible rider already holding 1 unpicked READY order."""
    if not settings.batching_enabled or not fresh_candidates:
        return None

    rows = await conn.fetch(
        """
        SELECT
            r.id AS rider_id,
            o.id AS order_id,
            o.drop_lat,
            o.drop_lng,
            rest.lat AS rest_lat,
            rest.lng AS rest_lng
        FROM riders r
        JOIN orders o ON o.rider_id = r.id
        JOIN restaurants rest ON rest.id = o.restaurant_id
        WHERE r.id = ANY($1::uuid[])
          AND r.load = 1
          AND r.load < r.capacity
          AND o.status = 'READY'
          AND NOT EXISTS (
              SELECT 1 FROM offers off
              WHERE off.rider_id = r.id AND off.status = 'PENDING'
          )
        """,
        fresh_candidates,
    )
    if not rows:
        return None

    by_rider = {str(row["rider_id"]): row for row in rows}
    ordered_ids = [rid for rid in fresh_candidates if rid in by_rider]
    positions = await redis.geopos(RIDERS_GEO_KEY, *ordered_ids)

    compatible: list[tuple[float, str]] = []
    for rid, pos in zip(ordered_ids, positions, strict=True):
        if pos is None:
            continue
        stored_lng, stored_lat = pos
        row = by_rider[rid]
        plan = evaluate_batch_plan(
            rider_lat=float(stored_lat),
            rider_lng=float(stored_lng),
            order_a=OrderRoutePoints(
                order_id=str(row["order_id"]),
                rest_lat=float(row["rest_lat"]),
                rest_lng=float(row["rest_lng"]),
                drop_lat=float(row["drop_lat"]),
                drop_lng=float(row["drop_lng"]),
            ),
            order_b=target_order,
            max_restaurant_distance_km=settings.batching_max_restaurant_distance_km,
            max_detour_km=settings.batching_max_detour_km,
        )
        if plan is not None:
            compatible.append((plan.max_detour_km, rid))

    compatible.sort(key=lambda item: item[0])
    return await _try_reserve_candidate(conn, [rid for _detour, rid in compatible])


class SurgeCache:
    """Short-lived per-worker cache to avoid scanning riders on every job during a burst."""

    def __init__(self, ttl_seconds: float = 1.0) -> None:
        self._ttl_seconds = ttl_seconds
        self._cached_at = 0.0
        self._state: SurgeState | None = None

    async def get(self, conn: asyncpg.Connection, redis: Redis, settings: Settings) -> SurgeState:
        now = time.monotonic()
        if self._state is not None and (now - self._cached_at) < self._ttl_seconds:
            return self._state
        state = await get_surge_state(conn, redis, settings)
        self._state = state
        self._cached_at = now
        return state


async def process_next_dispatch_job(
    pool: asyncpg.Pool,
    redis: Redis,
    settings: Settings,
    *,
    surge_cache: SurgeCache | None = None,
) -> bool:
    """Claim and process one ready dispatch job (lock order: job -> order -> offer -> rider)."""

    async def _op(conn: asyncpg.Connection) -> tuple[bool, dict[str, object] | None]:
        surge = (
            await surge_cache.get(conn, redis, settings)
            if surge_cache is not None
            else await get_surge_state(conn, redis, settings)
        )
        if surge.active:
            job = await conn.fetchrow(
                """
                SELECT j.id, j.order_id, j.attempts
                FROM jobs j
                JOIN orders o ON o.id = j.order_id
                WHERE j.kind = 'dispatch' AND j.run_at <= now()
                ORDER BY j.priority DESC, o.ready_at ASC NULLS LAST, j.run_at ASC, j.id ASC
                LIMIT 1
                FOR UPDATE OF j SKIP LOCKED
                """
            )
        else:
            job = await conn.fetchrow(
                """
                SELECT id, order_id, attempts
                FROM jobs
                WHERE kind = 'dispatch' AND run_at <= now()
                ORDER BY priority DESC, run_at ASC, id ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            )
        if job is None:
            return False, None

        job_id = int(job["id"])
        order_id = str(job["order_id"])
        order_id_var.set(order_id)

        order = await conn.fetchrow(
            """
            SELECT
                o.id,
                o.status,
                o.rider_id,
                o.drop_lat,
                o.drop_lng,
                r.lat AS rest_lat,
                r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1::uuid
            FOR UPDATE OF o
            """,
            order_id,
        )
        if order is None or order["status"] != "READY" or order["rider_id"] is not None:
            await conn.execute("DELETE FROM jobs WHERE id = $1", job_id)
            return True, None

        live_offer_exists = await conn.fetchval(
            """
            SELECT 1 FROM offers
            WHERE order_id = $1::uuid AND status IN ('PENDING', 'ACCEPTED')
            LIMIT 1
            """,
            order_id,
        )
        if live_offer_exists is not None:
            await conn.execute("DELETE FROM jobs WHERE id = $1", job_id)
            return True, None

        nearby = await find_nearby_online_riders(
            redis,
            lat=float(order["rest_lat"]),
            lng=float(order["rest_lng"]),
            radius_km=surge.effective_radius_km,
            offline_seconds=settings.rider_offline_seconds,
            count=settings.dispatch_candidate_count,
        )

        prior_rows = await conn.fetch(
            """
            SELECT rider_id, MAX(created_at) AS last_offered_at
            FROM offers
            WHERE order_id = $1::uuid
            GROUP BY rider_id
            """,
            order_id,
        )
        last_offered: dict[str, datetime] = {
            str(row["rider_id"]): row["last_offered_at"] for row in prior_rows
        }

        fresh_riders = [r for r in nearby if r.rider_id not in last_offered]
        fresh_candidate_ids = [r.rider_id for r in fresh_riders]
        batched = False

        chosen_rider_id = await _try_batch_reserve(
            conn,
            redis,
            fresh_candidates=fresh_candidate_ids,
            target_order=OrderRoutePoints(
                order_id=order_id,
                rest_lat=float(order["rest_lat"]),
                rest_lng=float(order["rest_lng"]),
                drop_lat=float(order["drop_lat"]),
                drop_lng=float(order["drop_lng"]),
            ),
            settings=settings,
        )
        if chosen_rider_id is not None:
            batched = True
        elif surge.active and fresh_candidate_ids:
            load_rows = await conn.fetch(
                """
                SELECT id, load
                FROM riders
                WHERE id = ANY($1::uuid[]) AND load < capacity
                """,
                fresh_candidate_ids,
            )
            load_map = {str(row["id"]): int(row["load"]) for row in load_rows}
            ranked_ids = rank_surge_candidates(
                [
                    (r.rider_id, r.distance_km, load_map[r.rider_id])
                    for r in fresh_riders
                    if r.rider_id in load_map
                ],
                near_tie_km=settings.surge_near_tie_km,
            )
            chosen_rider_id = await _try_reserve_candidate(conn, ranked_ids)
        else:
            chosen_rider_id = await _try_reserve_candidate(conn, fresh_candidate_ids)

        if chosen_rider_id is None and last_offered:
            now_dt = await conn.fetchval("SELECT now()")
            now_utc = now_dt if isinstance(now_dt, datetime) else datetime.now(UTC)
            cooldown = settings.dispatch_round_cooldown_seconds
            cooled_candidates = sorted(
                (
                    (last_offered[r.rider_id], r.distance_km, r.rider_id)
                    for r in nearby
                    if r.rider_id in last_offered
                    and (now_utc - last_offered[r.rider_id]).total_seconds() >= cooldown
                ),
                key=lambda item: (item[0], item[1]),
            )
            chosen_rider_id = await _try_reserve_candidate(
                conn,
                [item[2] for item in cooled_candidates],
            )

        if chosen_rider_id is None:
            await conn.execute(
                """
                UPDATE jobs
                SET run_at = now() + make_interval(secs => $2::double precision),
                    attempts = attempts + 1
                WHERE id = $1
                """,
                job_id,
                float(settings.dispatch_retry_seconds),
            )
            return True, {
                "event": "dispatch_rescheduled",
                "order_id": order_id,
                "attempts": int(job["attempts"]) + 1,
                "surge_active": surge.active,
            }

        offer_id = await conn.fetchval(
            """
            INSERT INTO offers (order_id, rider_id, status, expires_at)
            VALUES (
                $1::uuid,
                $2::uuid,
                'PENDING',
                now() + make_interval(secs => $3::double precision)
            )
            RETURNING id
            """,
            order_id,
            chosen_rider_id,
            float(settings.dispatch_offer_ttl_seconds),
        )
        await conn.execute("DELETE FROM jobs WHERE id = $1", job_id)
        return True, {
            "event": "offer_created",
            "order_id": order_id,
            "offer_id": str(offer_id),
            "rider_id": chosen_rider_id,
            "batched": batched,
            "surge_active": surge.active,
        }

    # Skip transaction and surge scans completely when no dispatch job is due.
    async with acquire_connection(pool) as check_conn:
        has_due = await check_conn.fetchval(
            "SELECT 1 FROM jobs WHERE kind = 'dispatch' AND run_at <= now() LIMIT 1"
        )
        if has_due is None:
            return False

        for attempt in range(1, 4):
            try:
                async with check_conn.transaction():
                    worked, log_info = await _op(check_conn)
                break
            except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
                if attempt >= 3:
                    raise
                logger.warning("Retrying transaction after conflict", extra={"attempt": attempt})
    if log_info is not None:
        event_name = str(log_info.pop("event"))
        logger.info(event_name, extra=log_info)
    return worked


async def expire_overdue_offers(pool: asyncpg.Pool, *, batch_size: int = 100) -> int:
    """Expire overdue PENDING offers, free reserved load, and requeue dispatch jobs."""
    async with acquire_connection(pool) as conn:
        candidates = await conn.fetch(
            """
            SELECT id, order_id
            FROM offers
            WHERE status = 'PENDING' AND expires_at <= now()
            ORDER BY expires_at ASC, id ASC
            LIMIT $1
            """,
            batch_size,
        )

    expired_count = 0
    for candidate in candidates:
        offer_id = str(candidate["id"])
        order_id = str(candidate["order_id"])

        async def _expire_one(
            conn: asyncpg.Connection,
            *,
            _offer_id: str = offer_id,
            _order_id: str = order_id,
        ) -> tuple[bool, str | None]:
            # Lock order first to match accept/cancel lock order.
            order_row = await conn.fetchrow(
                "SELECT id, status, rider_id FROM orders WHERE id = $1::uuid FOR UPDATE",
                _order_id,
            )
            expired_rider = await conn.fetchval(
                """
                UPDATE offers
                SET status = 'EXPIRED'
                WHERE id = $1::uuid
                  AND status = 'PENDING'
                  AND expires_at <= now()
                RETURNING rider_id
                """,
                _offer_id,
            )
            if expired_rider is None:
                return False, None

            rider_id = str(expired_rider)
            await conn.execute(
                "UPDATE riders SET load = load - 1 WHERE id = $1::uuid",
                rider_id,
            )
            if (
                order_row is not None
                and order_row["status"] == "READY"
                and order_row["rider_id"] is None
            ):
                await conn.execute(
                    """
                    INSERT INTO jobs (kind, order_id, run_at, priority, attempts)
                    VALUES ('dispatch', $1::uuid, now(), 0, 0)
                    ON CONFLICT (kind, order_id) DO NOTHING
                    """,
                    _order_id,
                )
            return True, rider_id

        did_expire, expired_rider_id = await run_with_tx_retry(pool, _expire_one)
        if did_expire:
            expired_count += 1
            logger.info(
                "offer_expired",
                extra={"order_id": order_id, "offer_id": offer_id, "rider_id": expired_rider_id},
            )

    return expired_count
