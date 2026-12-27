"""Unit and integration tests for Phase 9 bonus features: rate limit, surge, and batching."""

from __future__ import annotations

import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from app.config import Settings
from app.domain.batching import OrderRoutePoints, evaluate_batch_plan
from app.domain.dispatch import accept_offer, process_next_dispatch_job
from app.domain.eta import compute_eta
from app.domain.payments import compute_webhook_signature
from app.domain.surge import compute_surge_state, rank_surge_candidates

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]
SettingsFactory = Callable[..., Settings]


def test_surge_state_and_candidate_ranking_unit(make_settings: SettingsFactory) -> None:
    settings = make_settings(
        surge_enabled=True,
        dispatch_radius_km=5.0,
        surge_ratio_threshold=0.5,
        surge_radius_multiplier=1.5,
        surge_near_tie_km=0.5,
    )
    calm = compute_surge_state(waiting_ready_orders=1, free_rider_slots=4, settings=settings)
    assert calm.active is False
    assert calm.effective_radius_km == 5.0

    hot = compute_surge_state(waiting_ready_orders=2, free_rider_slots=4, settings=settings)
    assert hot.active is True
    assert hot.effective_radius_km == 7.5

    no_slots = compute_surge_state(waiting_ready_orders=1, free_rider_slots=0, settings=settings)
    assert no_slots.active is True
    assert no_slots.ratio is None

    ranked = rank_surge_candidates(
        [("busy-near", 0.2, 1), ("free-tie", 0.5, 0), ("free-far", 2.0, 0)],
        near_tie_km=0.5,
    )
    assert ranked == ["free-tie", "busy-near", "free-far"]


def test_batch_plan_and_eta_with_extra_stop_unit() -> None:
    order_a = OrderRoutePoints(
        order_id="ord-a",
        rest_lat=12.9716,
        rest_lng=77.5946,
        drop_lat=12.9816,
        drop_lng=77.5946,
    )
    order_b_good = OrderRoutePoints(
        order_id="ord-b",
        rest_lat=12.9720,
        rest_lng=77.5946,
        drop_lat=12.9850,
        drop_lng=77.5946,
    )
    plan = evaluate_batch_plan(
        rider_lat=12.9700,
        rider_lng=77.5946,
        order_a=order_a,
        order_b=order_b_good,
        max_restaurant_distance_km=0.5,
        max_detour_km=1.5,
    )
    assert plan is not None
    assert [stop["seq"] for stop in plan.stops] == [1, 2, 3, 4]

    # Restaurants > 500 m apart cannot batch.
    order_b_far_rest = OrderRoutePoints(
        order_id="ord-far-rest",
        rest_lat=12.9816,
        rest_lng=77.5946,
        drop_lat=12.9850,
        drop_lng=77.5946,
    )
    assert (
        evaluate_batch_plan(
            rider_lat=12.9700,
            rider_lng=77.5946,
            order_a=order_a,
            order_b=order_b_far_rest,
            max_restaurant_distance_km=0.5,
            max_detour_km=1.5,
        )
        is None
    )

    # Opposite drop directions exceed detour limit.
    order_b_opposite = OrderRoutePoints(
        order_id="ord-opp",
        rest_lat=12.9720,
        rest_lng=77.5946,
        drop_lat=12.9416,
        drop_lng=77.5946,
    )
    assert (
        evaluate_batch_plan(
            rider_lat=12.9700,
            rider_lng=77.5946,
            order_a=order_a,
            order_b=order_b_opposite,
            max_restaurant_distance_km=0.5,
            max_detour_km=1.5,
        )
        is None
    )

    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    solo_eta = compute_eta(
        status="PICKED_UP",
        rest_lat=order_b_good.rest_lat,
        rest_lng=order_b_good.rest_lng,
        drop_lat=order_b_good.drop_lat,
        drop_lng=order_b_good.drop_lng,
        prep_minutes=10,
        rider_id="r1",
        rider_lat=12.9720,
        rider_lng=77.5946,
        created_at=now,
        now=now,
    )
    batched_eta = compute_eta(
        status="PICKED_UP",
        rest_lat=order_b_good.rest_lat,
        rest_lng=order_b_good.rest_lng,
        drop_lat=order_b_good.drop_lat,
        drop_lng=order_b_good.drop_lng,
        prep_minutes=10,
        rider_id="r1",
        rider_lat=12.9720,
        rider_lng=77.5946,
        created_at=now,
        now=now,
        order_id="ord-b",
        batch_stops=plan.stops,
    )
    assert solo_eta.eta_seconds is not None and batched_eta.eta_seconds is not None
    assert batched_eta.eta_seconds >= solo_eta.eta_seconds
    assert batched_eta.note is not None and "batch" in batched_eta.note.lower()


async def test_rate_limiting_ping_and_login_return_429_with_retry_after(
    app_client: AppClientFactory,
    redis_client: Redis,
) -> None:
    async with app_client(
        eval_enabled=True,
        rate_limit_enabled=True,
        rate_limit_pings_per_sec=2,
        rate_limit_login_per_min=2,
    ) as (_app, client):
        actors = (
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": 1,
                    "restaurants": 0,
                    "customers": 0,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        ).json()
        rider = actors["riders"][0]
        r_h = {"Authorization": f"Bearer {rider['token']}"}

        p1 = await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946},
            headers=r_h,
        )
        p2 = await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9717, "lng": 77.5946},
            headers=r_h,
        )
        p3 = await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9718, "lng": 77.5946},
            headers=r_h,
        )
        assert p1.status_code == 200 and p2.status_code == 200
        assert p3.status_code == 429
        assert p3.json()["error"]["code"] == "RATE_LIMITED"
        assert int(p3.headers["retry-after"]) >= 1
        assert await redis_client.ttl(f"rl:pings:{rider['id']}") > 0

        # Login rate limit applies per email and per IP.
        for _ in range(2):
            r = await client.post(
                "/api/auth/login",
                json={"email": "nobody@example.com", "password": "bad-password"},
            )
            assert r.status_code == 401

        blocked = await client.post(
            "/api/auth/login",
            json={"email": "nobody@example.com", "password": "bad-password"},
        )
        assert blocked.status_code == 429
        assert int(blocked.headers["retry-after"]) >= 1


async def _make_ready_order(
    client: httpx.AsyncClient,
    secret: str,
    *,
    rest_id: str,
    rest_token: str,
    cust_token: str,
    drop_lat: float,
    drop_lng: float,
) -> str:
    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "Combo", "quantity": 1, "unit_price": 250}],
                "delivery": {"lat": drop_lat, "lng": drop_lng},
            },
            headers={
                "Authorization": f"Bearer {cust_token}",
                "Idempotency-Key": f"bonus-{secrets.token_hex(6)}",
            },
        )
    ).json()
    order_id = str(order["id"])
    raw = json.dumps(
        {
            "id": f"evt-{secrets.token_hex(6)}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": order["total"]},
        }
    ).encode("utf-8")
    ts = int(time.time())
    sig = compute_webhook_signature(secret, ts, raw)
    assert (
        await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"},
        )
    ).status_code == 200
    rest_h = {"Authorization": f"Bearer {rest_token}"}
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
    return order_id


async def test_surge_prioritizes_oldest_and_less_loaded_rider_and_exposes_metrics(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    admin_email = "surge-admin@example.com"
    admin_pw = secrets.token_urlsafe(12)
    settings = make_settings(
        eval_enabled=True,
        payment_webhook_secret=secret,
        surge_enabled=True,
        batching_enabled=False,
        surge_ratio_threshold=0.5,
        surge_near_tie_km=0.5,
        dispatch_radius_km=5.0,
        surge_radius_multiplier=1.5,
    )
    async with app_client(
        eval_enabled=True,
        payment_webhook_secret=secret,
        admin_email=admin_email,
        admin_password=admin_pw,
        surge_enabled=True,
        surge_ratio_threshold=0.5,
        surge_radius_multiplier=1.5,
    ) as (_app, client):
        actors = (
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        ).json()
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]
        busy_near, free_tie = actors["riders"][0], actors["riders"][1]

        await client.post(
            f"/api/riders/{busy_near['id']}/location",
            json={"lat": 12.9717, "lng": 77.5946},
            headers={"Authorization": f"Bearer {busy_near['token']}"},
        )
        await client.post(
            f"/api/riders/{free_tie['id']}/location",
            json={"lat": 12.9730, "lng": 77.5946},
            headers={"Authorization": f"Bearer {free_tie['token']}"},
        )

        older = await _make_ready_order(
            client,
            secret,
            rest_id=rest["id"],
            rest_token=rest["token"],
            cust_token=cust["token"],
            drop_lat=12.98,
            drop_lng=77.60,
        )
        newer = await _make_ready_order(
            client,
            secret,
            rest_id=rest["id"],
            rest_token=rest["token"],
            cust_token=cust["token"],
            drop_lat=12.981,
            drop_lng=77.601,
        )

        async with db_pool.acquire() as conn:
            # Make older order wait longer, even though newer's job run_at is earlier.
            await conn.execute(
                "UPDATE orders SET ready_at = now() - interval '60 seconds' WHERE id = $1::uuid",
                older,
            )
            await conn.execute(
                "UPDATE jobs SET run_at = now() - interval '10 seconds' WHERE order_id = $1::uuid",
                newer,
            )
            # Mark busy_near as carrying 1 active load so free_tie wins the surge near-tie.
            await conn.execute(
                "UPDATE riders SET load = 1 WHERE id = $1::uuid",
                busy_near["id"],
            )

        admin_token = (
            await client.post(
                "/api/auth/login",
                json={"email": admin_email, "password": admin_pw},
            )
        ).json()["token"]
        metrics = (
            await client.get(
                "/api/admin/metrics",
                headers={"Authorization": f"Bearer {admin_token}"},
            )
        ).json()
        assert metrics["surge"]["active"] is True
        assert metrics["surge"]["effective_radius_km"] == 7.5

        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("SELECT order_id, rider_id FROM offers LIMIT 1")
            assert str(row["order_id"]) == older
            assert str(row["rider_id"]) == free_tie["id"]


async def test_batching_assigns_second_compatible_order_and_stores_stops(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(
        eval_enabled=True,
        payment_webhook_secret=secret,
        batching_enabled=True,
        batching_max_restaurant_distance_km=0.5,
        batching_max_detour_km=1.5,
        surge_enabled=False,
    )
    async with app_client(
        eval_enabled=True,
        payment_webhook_secret=secret,
        batching_enabled=True,
        surge_enabled=False,
    ) as (_app, client):
        actors = (
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        ).json()
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]
        cust_h = {"Authorization": f"Bearer {cust['token']}"}
        rider_batched, rider_empty = actors["riders"][0], actors["riders"][1]

        # rider_batched is nearest, rider_empty is farther (still inside 5 km).
        await client.post(
            f"/api/riders/{rider_batched['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946},
            headers={"Authorization": f"Bearer {rider_batched['token']}"},
        )
        await client.post(
            f"/api/riders/{rider_empty['id']}/location",
            json={"lat": 12.9900, "lng": 77.5946},
            headers={"Authorization": f"Bearer {rider_empty['token']}"},
        )

        order1 = await _make_ready_order(
            client,
            secret,
            rest_id=rest["id"],
            rest_token=rest["token"],
            cust_token=cust["token"],
            drop_lat=12.9816,
            drop_lng=77.5946,
        )
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True
        offer1 = (
            await client.get(
                f"/api/riders/{rider_batched['id']}/offers",
                headers={"Authorization": f"Bearer {rider_batched['token']}"},
            )
        ).json()["offers"][0]["offer_id"]
        await accept_offer(
            db_pool,
            rider_id=rider_batched["id"],
            offer_id=offer1,
            redis=redis_client,
            settings=settings,
        )

        # Second order along the exact same corridor batches onto rider_batched.
        order2 = await _make_ready_order(
            client,
            secret,
            rest_id=rest["id"],
            rest_token=rest["token"],
            cust_token=cust["token"],
            drop_lat=12.9846,
            drop_lng=77.5946,
        )
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True
        offer2_list = (
            await client.get(
                f"/api/riders/{rider_batched['id']}/offers",
                headers={"Authorization": f"Bearer {rider_batched['token']}"},
            )
        ).json()["offers"]
        assert len(offer2_list) == 1 and offer2_list[0]["order_id"] == order2

        assert (
            await client.post(
                f"/api/riders/{rider_batched['id']}/offers/{offer2_list[0]['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider_batched['token']}"},
            )
        ).status_code == 200

        o1_body = (await client.get(f"/api/orders/{order1}", headers=cust_h)).json()
        o2_body = (await client.get(f"/api/orders/{order2}", headers=cust_h)).json()
        assert o1_body["batch_group_id"] is not None
        assert o1_body["batch_group_id"] == o2_body["batch_group_id"]
        assert len(o1_body["batch_stops"]) == 4
        assert o1_body["batch_stops"] == o2_body["batch_stops"]

        async with db_pool.acquire() as conn:
            load = await conn.fetchval(
                "SELECT load FROM riders WHERE id = $1::uuid",
                rider_batched["id"],
            )
            assert load == 2


async def test_dispatch_skips_surge_state_when_jobs_empty(
    db_pool: asyncpg.Pool,
    redis_client: Redis,
    make_settings: SettingsFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Idle dispatch checks must not call get_surge_state or scan riders when no job is due."""
    from app.domain import dispatch as dispatch_mod

    settings = make_settings(surge_enabled=True)
    surge_calls = 0
    orig_get_surge = dispatch_mod.get_surge_state

    async def _counting_surge(conn: asyncpg.Connection, rds: Redis, cfg: Settings) -> object:
        nonlocal surge_calls
        surge_calls += 1
        return await orig_get_surge(conn, rds, cfg)

    monkeypatch.setattr(dispatch_mod, "get_surge_state", _counting_surge)

    for _ in range(5):
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is False
    assert surge_calls == 0


async def test_surge_ignores_offline_and_stale_riders(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    """Offline and >60s-stale riders must not inflate free_rider_slots or suppress surge."""
    from app.domain.locations import RIDERS_SEEN_KEY
    from app.domain.surge import get_surge_state

    secret = secrets.token_hex(16)
    admin_email = "surge-offline-admin@example.com"
    admin_pw = secrets.token_urlsafe(12)
    settings = make_settings(
        surge_enabled=True,
        surge_ratio_threshold=0.5,
        surge_radius_multiplier=1.5,
        dispatch_radius_km=5.0,
    )
    async with app_client(
        eval_enabled=True,
        payment_webhook_secret=secret,
        admin_email=admin_email,
        admin_password=admin_pw,
        surge_enabled=True,
        surge_ratio_threshold=0.5,
        surge_radius_multiplier=1.5,
        dispatch_radius_km=5.0,
    ) as (_app, client):
        actors = (
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": 4,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        ).json()
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]
        stale_rider = actors["riders"][0]
        await redis_client.zadd(RIDERS_SEEN_KEY, {stale_rider["id"]: time.time() - 61})

        await _make_ready_order(
            client,
            secret,
            rest_id=rest["id"],
            rest_token=rest["token"],
            cust_token=cust["token"],
            drop_lat=12.98,
            drop_lng=77.60,
        )

        admin_token = (
            await client.post(
                "/api/auth/login",
                json={"email": admin_email, "password": admin_pw},
            )
        ).json()["token"]
        metrics = (
            await client.get(
                "/api/admin/metrics",
                headers={"Authorization": f"Bearer {admin_token}"},
            )
        ).json()
        assert metrics["online_riders"] == 0
        assert metrics["total_riders"] == 4
        assert metrics["free_rider_slots"] == 0
        assert metrics["surge"]["waiting_ready_orders"] == 1
        assert metrics["surge"]["free_rider_slots"] == 0
        assert metrics["surge"]["active"] is True
        assert metrics["surge"]["ratio"] is None
        assert metrics["surge"]["effective_radius_km"] == 7.5

        async with db_pool.acquire() as conn:
            surge = await get_surge_state(conn, redis_client, settings)
        assert surge.free_rider_slots == 0
        assert surge.active is True
        assert surge.ratio is None
        assert surge.effective_radius_km == 7.5
