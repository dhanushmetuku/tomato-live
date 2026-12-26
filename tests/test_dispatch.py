"""Integration and concurrency race tests for dispatch, offers, and expiry."""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import httpx
from fastapi import FastAPI
from redis.asyncio import Redis

from app.config import Settings
from app.domain.dispatch import accept_offer, expire_overdue_offers, process_next_dispatch_job
from app.domain.locations import RIDERS_GEO_KEY, RIDERS_SEEN_KEY, rider_orders_key
from app.domain.payments import compute_webhook_signature
from app.errors import AppError

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]
SettingsFactory = Callable[..., Settings]


async def _provision(
    client: httpx.AsyncClient,
    *,
    riders: int = 3,
    restaurants: int = 1,
    customers: int = 1,
    rider_capacity: int = 2,
) -> dict[str, list[dict[str, Any]]]:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": rider_capacity,
        },
    )
    assert resp.status_code == 200
    return resp.json()  # type: ignore[no-any-return]


async def _create_ready_order(
    client: httpx.AsyncClient,
    webhook_secret: str,
    *,
    restaurant_id: str,
    rest_token: str,
    cust_token: str,
) -> str:
    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": restaurant_id,
                "items": [{"name": "Thali", "quantity": 1, "unit_price": 300}],
                "delivery": {"lat": 12.98, "lng": 77.60},
            },
            headers={
                "Authorization": f"Bearer {cust_token}",
                "Idempotency-Key": f"disp-{secrets.token_hex(6)}",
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
    sig = compute_webhook_signature(webhook_secret, ts, raw)
    pay = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"},
    )
    assert pay.status_code == 200

    rest_h = {"Authorization": f"Bearer {rest_token}"}
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_h,
        )
    ).status_code == 200
    return order_id


async def _ping(
    client: httpx.AsyncClient,
    rider: dict[str, Any],
    *,
    lat: float,
    lng: float,
) -> None:
    resp = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": lat, "lng": lng},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert resp.status_code == 200


async def _assert_load_invariant(conn: asyncpg.Connection) -> None:
    rows = await conn.fetch(
        """
        SELECT
            r.id,
            r.capacity,
            r.load,
            (
                (SELECT count(*) FROM offers o WHERE o.rider_id = r.id AND o.status = 'PENDING')
                + (
                    SELECT count(*) FROM orders ord
                    WHERE ord.rider_id = r.id AND ord.status NOT IN ('DELIVERED', 'CANCELLED')
                )
            ) AS derived_load
        FROM riders r
        """
    )
    for row in rows:
        assert 0 <= row["load"] <= row["capacity"]
        assert row["load"] == row["derived_load"]


async def test_dispatch_end_to_end_and_repeat_accept(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1)
        nearest, farther = actors["riders"][0], actors["riders"][1]
        await _ping(client, nearest, lat=12.9717, lng=77.5947)
        await _ping(client, farther, lat=12.9790, lng=77.6020)

        order_id = await _create_ready_order(
            client,
            secret,
            restaurant_id=actors["restaurants"][0]["id"],
            rest_token=actors["restaurants"][0]["token"],
            cust_token=actors["customers"][0]["token"],
        )

        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        nearest_h = {"Authorization": f"Bearer {nearest['token']}"}
        farther_h = {"Authorization": f"Bearer {farther['token']}"}

        # Another rider cannot view or accept nearest's offers.
        assert (
            await client.get(f"/api/riders/{nearest['id']}/offers", headers=farther_h)
        ).status_code == 403

        offers_resp = await client.get(f"/api/riders/{nearest['id']}/offers", headers=nearest_h)
        assert offers_resp.status_code == 200
        offers = offers_resp.json()["offers"]
        assert len(offers) == 1
        assert offers[0]["order_id"] == order_id
        offer_id = offers[0]["offer_id"]

        assert (
            await client.post(
                f"/api/riders/{farther['id']}/offers/{offer_id}/accept",
                headers=farther_h,
            )
        ).status_code == 403

        first_acc = await client.post(
            f"/api/riders/{nearest['id']}/offers/{offer_id}/accept",
            headers=nearest_h,
        )
        assert first_acc.status_code == 200
        assert first_acc.json()["status"] == "ACCEPTED"

        # Repeat accept by winner returns 200 and does not change load.
        repeat_acc = await client.post(
            f"/api/riders/{nearest['id']}/offers/{offer_id}/accept",
            headers=nearest_h,
        )
        assert repeat_acc.status_code == 200

        # Active order is tracked in Redis rider set immediately after accept.
        assert await redis_client.smembers(rider_orders_key(nearest["id"])) == {order_id}

        async with db_pool.acquire() as conn:
            await _assert_load_invariant(conn)
            assert (
                await conn.fetchval("SELECT load FROM riders WHERE id = $1::uuid", nearest["id"])
                == 1
            )

        # Complete delivery frees rider slot and Redis set.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "PICKED_UP"},
                headers=nearest_h,
            )
        ).status_code == 200
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "DELIVERED"},
                headers=nearest_h,
            )
        ).status_code == 200

        async with db_pool.acquire() as conn:
            await _assert_load_invariant(conn)
            assert (
                await conn.fetchval("SELECT load FROM riders WHERE id = $1::uuid", nearest["id"])
                == 0
            )
        assert await redis_client.smembers(rider_orders_key(nearest["id"])) == set()


async def test_parallel_workers_on_one_order_create_one_live_offer(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=5, restaurants=1, customers=1)
        for i, rider in enumerate(actors["riders"]):
            await _ping(client, rider, lat=12.9716 + i * 0.0005, lng=77.5946)

        order_id = await _create_ready_order(
            client,
            secret,
            restaurant_id=actors["restaurants"][0]["id"],
            rest_token=actors["restaurants"][0]["token"],
            cust_token=actors["customers"][0]["token"],
        )

        results = await asyncio.gather(
            *(process_next_dispatch_job(db_pool, redis_client, settings) for _ in range(10))
        )
        assert results.count(True) == 1

    async with db_pool.acquire() as conn:
        live = await conn.fetchval(
            """
            SELECT count(*) FROM offers
            WHERE order_id = $1::uuid AND status IN ('PENDING', 'ACCEPTED')
            """,
            order_id,
        )
        assert live == 1
        assert await conn.fetchval("SELECT sum(load) FROM riders") == 1
        await _assert_load_invariant(conn)


async def test_parallel_dispatch_respects_rider_capacity(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1, rider_capacity=2)
        for rider in actors["riders"]:
            await _ping(client, rider, lat=12.9717, lng=77.5947)

        for _ in range(10):
            await _create_ready_order(
                client,
                secret,
                restaurant_id=actors["restaurants"][0]["id"],
                rest_token=actors["restaurants"][0]["token"],
                cust_token=actors["customers"][0]["token"],
            )

        # Run 5 concurrent worker loops until no jobs remain eligible right now.
        async def _drain() -> None:
            for _ in range(6):
                await process_next_dispatch_job(db_pool, redis_client, settings)

        await asyncio.gather(*(_drain() for _ in range(5)))

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM offers WHERE status = 'PENDING'") == 4
        assert await conn.fetchval("SELECT count(*) FROM jobs WHERE kind = 'dispatch'") == 6
        await _assert_load_invariant(conn)


async def test_late_accept_after_expiry_returns_409_and_moves_to_next_rider(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1)
        rider_a, rider_b = actors["riders"][0], actors["riders"][1]
        await _ping(client, rider_a, lat=12.9716, lng=77.5946)
        await _ping(client, rider_b, lat=12.9750, lng=77.5980)

        order_id = await _create_ready_order(
            client,
            secret,
            restaurant_id=actors["restaurants"][0]["id"],
            rest_token=actors["restaurants"][0]["token"],
            cust_token=actors["customers"][0]["token"],
        )

        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        a_h = {"Authorization": f"Bearer {rider_a['token']}"}
        b_h = {"Authorization": f"Bearer {rider_b['token']}"}
        offer_a = (await client.get(f"/api/riders/{rider_a['id']}/offers", headers=a_h)).json()[
            "offers"
        ][0]["offer_id"]

        # Simulate 30 s elapsed in PostgreSQL (no in-memory timers).
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = $1::uuid",
                offer_a,
            )

        assert (await client.get(f"/api/riders/{rider_a['id']}/offers", headers=a_h)).json()[
            "offers"
        ] == []

        late_accept = await client.post(
            f"/api/riders/{rider_a['id']}/offers/{offer_a}/accept",
            headers=a_h,
        )
        assert late_accept.status_code == 409
        assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

        assert await expire_overdue_offers(db_pool) == 1
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        offers_b = (await client.get(f"/api/riders/{rider_b['id']}/offers", headers=b_h)).json()[
            "offers"
        ]
        assert len(offers_b) == 1 and offers_b[0]["order_id"] == order_id

    async with db_pool.acquire() as conn:
        await _assert_load_invariant(conn)


async def test_accept_racing_expiry_has_exactly_one_winner(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        await _ping(client, rider, lat=12.9716, lng=77.5946)

        for _ in range(10):
            order_id = await _create_ready_order(
                client,
                secret,
                restaurant_id=actors["restaurants"][0]["id"],
                rest_token=actors["restaurants"][0]["token"],
                cust_token=actors["customers"][0]["token"],
            )
            await process_next_dispatch_job(db_pool, redis_client, settings)

            async with db_pool.acquire() as conn:
                offer_id = str(
                    await conn.fetchval(
                        "SELECT id FROM offers WHERE order_id = $1::uuid",
                        order_id,
                    )
                )
                await conn.execute(
                    """
                    UPDATE offers
                    SET expires_at = now() - interval '10 milliseconds'
                    WHERE id = $1::uuid
                    """,
                    offer_id,
                )

            accept_res, expired_count = await asyncio.gather(
                accept_offer(db_pool, rider_id=rider["id"], offer_id=offer_id),
                expire_overdue_offers(db_pool),
                return_exceptions=True,
            )
            # Because expires_at is past, accept must lose and expiry must win cleanly.
            assert isinstance(accept_res, AppError) and accept_res.status_code == 409
            assert expired_count == 1

            async with db_pool.acquire() as conn:
                await _assert_load_invariant(conn)
                await conn.execute(
                    "UPDATE orders SET status = 'CANCELLED' WHERE id = $1::uuid",
                    order_id,
                )
                await conn.execute("DELETE FROM jobs WHERE order_id = $1::uuid", order_id)


async def test_accept_racing_cancel_keeps_load_exact(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        rider_h = {"Authorization": f"Bearer {rider['token']}"}
        await _ping(client, rider, lat=12.9716, lng=77.5946)

        for _ in range(10):
            order_id = await _create_ready_order(
                client,
                secret,
                restaurant_id=actors["restaurants"][0]["id"],
                rest_token=actors["restaurants"][0]["token"],
                cust_token=actors["customers"][0]["token"],
            )
            await process_next_dispatch_job(db_pool, redis_client, settings)
            offer_id = (
                await client.get(f"/api/riders/{rider['id']}/offers", headers=rider_h)
            ).json()["offers"][0]["offer_id"]

            acc_resp, cancel_resp = await asyncio.gather(
                client.post(
                    f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                    headers=rider_h,
                ),
                client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": "CANCELLED"},
                    headers=rest_h,
                ),
            )
            assert cancel_resp.status_code == 200
            assert acc_resp.status_code in (200, 409)

            async with db_pool.acquire() as conn:
                await _assert_load_invariant(conn)
                assert (
                    await conn.fetchval("SELECT load FROM riders WHERE id = $1::uuid", rider["id"])
                    == 0
                )


async def test_silent_rider_skipped_and_cooldown_reoffers_never_dropping_order(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(
        eval_enabled=True,
        payment_webhook_secret=secret,
        dispatch_round_cooldown_seconds=30,
    )
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client, riders=2, restaurants=1, customers=1)
        silent_nearest, online_farther = actors["riders"][0], actors["riders"][1]

        # Nearest rider silent for 61 s; farther rider online.
        await redis_client.geoadd(RIDERS_GEO_KEY, (77.5946, 12.9716, silent_nearest["id"]))
        await redis_client.zadd(RIDERS_SEEN_KEY, {silent_nearest["id"]: time.time() - 61})
        await _ping(client, online_farther, lat=12.9750, lng=77.5980)

        order_id = await _create_ready_order(
            client,
            secret,
            restaurant_id=actors["restaurants"][0]["id"],
            rest_token=actors["restaurants"][0]["token"],
            cust_token=actors["customers"][0]["token"],
        )

        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        async with db_pool.acquire() as conn:
            offered_rider = str(
                await conn.fetchval(
                    "SELECT rider_id FROM offers WHERE order_id = $1::uuid AND status = 'PENDING'",
                    order_id,
                )
            )
            assert offered_rider == online_farther["id"]

            # Expire offer immediately; before cooldown elapses, job stays queued (never dropped).
            await conn.execute(
                """
                UPDATE offers
                SET expires_at = now() - interval '1 second'
                WHERE order_id = $1::uuid
                """,
                order_id,
            )
        assert await expire_overdue_offers(db_pool) == 1
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True

        async with db_pool.acquire() as conn:
            job_count = await conn.fetchval(
                "SELECT count(*) FROM jobs WHERE order_id = $1::uuid",
                order_id,
            )
            assert job_count == 1
            # Advance previous offer beyond cooldown so Round 2 re-offers the online rider.
            await conn.execute(
                """
                UPDATE offers
                SET created_at = now() - interval '35 seconds'
                WHERE order_id = $1::uuid
                """,
                order_id,
            )
            await conn.execute(
                "UPDATE jobs SET run_at = now() - interval '1 second' WHERE order_id = $1::uuid",
                order_id,
            )

        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True
        async with db_pool.acquire() as conn:
            pending_count = await conn.fetchval(
                "SELECT count(*) FROM offers WHERE order_id = $1::uuid AND status = 'PENDING'",
                order_id,
            )
            assert pending_count == 1
            await _assert_load_invariant(conn)
