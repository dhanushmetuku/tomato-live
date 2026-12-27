"""Integration tests for rider location ingestion, Redis GEO search, and offline sweeps."""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from app.domain.locations import (
    RIDERS_GEO_KEY,
    RIDERS_SEEN_KEY,
    RIDERS_SILENT_FLAGGED_KEY,
    find_nearby_online_riders,
    flag_silent_active_riders,
    order_channel,
    rebuild_rider_order_sets,
    record_rider_location,
    rider_orders_key,
    sweep_stale_riders,
)

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


async def _provision(
    client: httpx.AsyncClient,
    *,
    riders: int = 3,
    restaurants: int = 1,
    customers: int = 1,
) -> dict[str, list[dict[str, Any]]]:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    return resp.json()  # type: ignore[no-any-return]


async def test_location_auth_and_coordinate_validation(app_client: AppClientFactory) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1)
        r1 = actors["riders"][0]
        r2 = actors["riders"][1]
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        r1_h = {"Authorization": f"Bearer {r1['token']}"}

        # Non-rider rejected.
        assert (
            await client.post(
                f"/api/riders/{r1['id']}/location",
                json={"lat": 12.97, "lng": 77.59},
                headers=cust_h,
            )
        ).status_code == 403

        # Rider cannot spoof another rider's location.
        assert (
            await client.post(
                f"/api/riders/{r2['id']}/location",
                json={"lat": 12.97, "lng": 77.59},
                headers=r1_h,
            )
        ).status_code == 403

        # Out-of-range latitude (outside Redis Web Mercator limit) and longitude return 400.
        for bad in ({"lat": 86.0, "lng": 77.59}, {"lat": 12.97, "lng": 181.0}):
            resp = await client.post(
                f"/api/riders/{r1['id']}/location",
                json=bad,
                headers=r1_h,
            )
            assert resp.status_code == 400
            assert resp.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_location_ping_stores_redis_geo_and_publishes_to_active_orders(
    app_client: AppClientFactory,
    redis_client: Redis,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision(client, riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        rider_id = rider["id"]
        headers = {"Authorization": f"Bearer {rider['token']}"}

        order_id = "00000000-0000-0000-0000-000000000123"
        await redis_client.sadd(rider_orders_key(rider_id), order_id)

        pubsub = redis_client.pubsub()
        await pubsub.subscribe(order_channel(order_id))
        try:
            # Consume subscription confirmation frame.
            confirm = await pubsub.get_message(ignore_subscribe_messages=False, timeout=2.0)
            assert confirm is not None and confirm["type"] == "subscribe"

            resp = await client.post(
                f"/api/riders/{rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers=headers,
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["rider_id"] == rider_id
            assert body["online"] is True
            assert body["published_orders"] == 1

            pos = await redis_client.geopos(RIDERS_GEO_KEY, rider_id)
            assert pos and pos[0] is not None
            stored_lng, stored_lat = pos[0]
            assert stored_lng == pytest.approx(77.5946, abs=1e-4)
            assert stored_lat == pytest.approx(12.9716, abs=1e-4)

            seen_score = await redis_client.zscore(RIDERS_SEEN_KEY, rider_id)
            assert seen_score is not None

            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
            assert msg is not None
            event = json.loads(msg["data"])
            assert event["event"] == "location"
            assert event["order_id"] == order_id
            assert event["rider_id"] == rider_id
            assert event["lat"] == 12.9716
            assert event["lng"] == 77.5946
        finally:
            await pubsub.aclose()


async def test_nearest_online_filtering_and_atomic_offline_sweep(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    now = time.time()
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision(client, riders=3, restaurants=1, customers=1)
        near_online = actors["riders"][0]["id"]
        far_online = actors["riders"][1]["id"]
        stale_nearest = actors["riders"][2]["id"]
        rest_id = actors["restaurants"][0]["id"]
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}

        # Place stale rider closest, near online second, far online beyond 2 km.
        await redis_client.geoadd(RIDERS_GEO_KEY, (77.5946, 12.9716, stale_nearest))
        await redis_client.zadd(RIDERS_SEEN_KEY, {stale_nearest: now - 61})

        await redis_client.geoadd(RIDERS_GEO_KEY, (77.5955, 12.9720, near_online))
        await redis_client.zadd(RIDERS_SEEN_KEY, {near_online: now - 10})

        await redis_client.geoadd(RIDERS_GEO_KEY, (77.6500, 12.9716, far_online))
        await redis_client.zadd(RIDERS_SEEN_KEY, {far_online: now - 5})

        nearby = await find_nearby_online_riders(
            redis_client,
            lat=12.9716,
            lng=77.5946,
            radius_km=2.0,
            offline_seconds=60,
            now_unix=now,
        )
        assert [r.rider_id for r in nearby] == [near_online]

        # Give the stale rider an active PICKED_UP order; sweep must flag it and keep assignment.
        order_id = (
            await client.post(
                "/api/orders",
                json={
                    "restaurant_id": rest_id,
                    "items": [{"name": "Wrap", "quantity": 1, "unit_price": 150}],
                    "delivery": {"lat": 12.98, "lng": 77.60},
                },
                headers={**cust_h, "Idempotency-Key": f"silent-{secrets.token_hex(4)}"},
            )
        ).json()["id"]

        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'SUCCEEDED' WHERE id = $1::uuid",
                order_id,
            )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_h,
        )
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE riders SET load = 1 WHERE id = $1::uuid",
                stale_nearest,
            )
            await conn.execute(
                "UPDATE orders SET rider_id = $1::uuid, status = 'PICKED_UP' WHERE id = $2::uuid",
                stale_nearest,
                order_id,
            )

        removed = await sweep_stale_riders(redis_client, offline_seconds=60, now_unix=now)
        assert removed == [stale_nearest]
        assert await redis_client.zscore(RIDERS_SEEN_KEY, stale_nearest) is None
        assert await redis_client.geopos(RIDERS_GEO_KEY, stale_nearest) == [None]
        assert await redis_client.zscore(RIDERS_SEEN_KEY, near_online) is not None

        flagged = await flag_silent_active_riders(
            db_pool,
            redis_client,
            offline_seconds=60,
            now_unix=now,
        )
        assert flagged == {stale_nearest}
        assert await redis_client.sismember(RIDERS_SILENT_FLAGGED_KEY, stale_nearest)

        async with db_pool.acquire() as conn:
            assigned_rider = await conn.fetchval(
                "SELECT rider_id FROM orders WHERE id = $1::uuid",
                order_id,
            )
            assert str(assigned_rider) == stale_nearest


async def test_rebuild_rider_order_sets_and_delivery_srem(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1)
        rider_a = actors["riders"][0]
        rider_b = actors["riders"][1]
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        rider_a_h = {"Authorization": f"Bearer {rider_a['token']}"}

        order_id = (
            await client.post(
                "/api/orders",
                json={
                    "restaurant_id": actors["restaurants"][0]["id"],
                    "items": [{"name": "Pasta", "quantity": 1, "unit_price": 240}],
                    "delivery": {"lat": 12.98, "lng": 77.60},
                },
                headers={**cust_h, "Idempotency-Key": f"rebuild-{secrets.token_hex(4)}"},
            )
        ).json()["id"]

        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'SUCCEEDED' WHERE id = $1::uuid",
                order_id,
            )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_h,
        )
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE riders SET load = 1 WHERE id = $1::uuid", rider_a["id"])
            await conn.execute(
                "UPDATE orders SET rider_id = $1::uuid WHERE id = $2::uuid",
                rider_a["id"],
                order_id,
            )

        # Introduce drift: rider_a missing active order, rider_b has a bogus order.
        await redis_client.sadd(rider_orders_key(rider_b["id"]), "bogus-order")
        repaired = await rebuild_rider_order_sets(db_pool, redis_client)
        assert repaired == 2
        assert await redis_client.smembers(rider_orders_key(rider_a["id"])) == {order_id}
        assert await redis_client.smembers(rider_orders_key(rider_b["id"])) == set()

        # Delivering the order removes it from rider_a's Redis set post-commit.
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=rider_a_h,
        )
        delivered = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=rider_a_h,
        )
        assert delivered.status_code == 200
        assert await redis_client.smembers(rider_orders_key(rider_a["id"])) == set()

        # Confirm rebuild is now a no-op.
        assert await rebuild_rider_order_sets(db_pool, redis_client) == 0


async def test_location_ping_does_not_hit_postgres(app_client: AppClientFactory) -> None:
    """Confirm POST /api/riders/:id/location stays fast and independent of Postgres."""
    async with app_client(eval_enabled=True) as (app, client):
        actors = await _provision(client, riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        r_h = {"Authorization": f"Bearer {rider['token']}"}

        # Replace pool with a sentinel that would crash if anything attempted to acquire a conn.
        app.state.db_pool = None
        responses = await asyncio.gather(
            *(
                client.post(
                    f"/api/riders/{rider['id']}/location",
                    json={"lat": 12.9716, "lng": 77.5946},
                    headers=r_h,
                )
                for _ in range(10)
            )
        )
        assert all(r.status_code == 200 for r in responses)


async def test_silent_rider_warning_deduplicated_across_sweeps(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    """Silent-rider warning logs once per transition and re-arms after recovery."""
    import logging

    captured: list[str] = []

    class _Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.getMessage() == "Silent rider holds active order":
                captured.append(record.getMessage())

    handler = _Capture()
    loc_logger = logging.getLogger("app.domain.locations")

    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision(client, riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        order = (
            await client.post(
                "/api/orders",
                json={
                    "restaurant_id": actors["restaurants"][0]["id"],
                    "items": [{"name": "Tea", "quantity": 1, "unit_price": 20}],
                    "delivery": {"lat": 12.978, "lng": 77.600},
                },
                headers={**cust_h, "Idempotency-Key": "fix4-dedup"},
            )
        ).json()
        order_id = order["id"]
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'SUCCEEDED' WHERE id = $1::uuid",
                order_id,
            )
        await client.post(
            f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=rest_h
        )
        await client.post(
            f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=rest_h
        )
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET rider_id = $1::uuid, status = 'PICKED_UP' WHERE id = $2::uuid",
                rider["id"],
                order_id,
            )

        warned: set[tuple[str, str]] = set()
        now = time.time()
        loc_logger.addHandler(handler)
        try:
            for _ in range(4):
                await flag_silent_active_riders(
                    db_pool,
                    redis_client,
                    offline_seconds=60,
                    now_unix=now,
                    warned_pairs=warned,
                )
            assert len(captured) == 1

            # Recovery clears the pair, so a subsequent silence logs once again.
            await record_rider_location(
                redis_client, rider_id=rider["id"], lat=12.9716, lng=77.5946, now_unix=now
            )
            captured.clear()
            await flag_silent_active_riders(
                db_pool, redis_client, offline_seconds=60, now_unix=now, warned_pairs=warned
            )
            assert warned == set()
            await flag_silent_active_riders(
                db_pool, redis_client, offline_seconds=60, now_unix=now + 120, warned_pairs=warned
            )
            await flag_silent_active_riders(
                db_pool, redis_client, offline_seconds=60, now_unix=now + 125, warned_pairs=warned
            )
            assert len(captured) == 1
        finally:
            loc_logger.removeHandler(handler)
