"""Unit tests for the order state machine and integration tests for order API + idempotency."""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from app.domain.orders import (
    ORDER_TRANSITIONS,
    OrderItem,
    OrderStatus,
    PaymentStatus,
    compute_request_hash,
    compute_total,
    evaluate_transition,
)
from app.errors import AppError
from app.infra.security import Role

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]

ALL_STATUSES: tuple[OrderStatus, ...] = (
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
)
ALL_ROLES: tuple[Role, ...] = ("customer", "restaurant", "rider", "admin")


def test_every_transition_combination_unit() -> None:
    """Exhaustively check all 144 (from, to, role) tuples against ORDER_TRANSITIONS."""
    for from_status in ALL_STATUSES:
        for to_status in ALL_STATUSES:
            for role in ALL_ROLES:
                allowed = ORDER_TRANSITIONS.get((from_status, to_status))
                if allowed is None:
                    with pytest.raises(AppError) as exc_info:
                        evaluate_transition(from_status, to_status, role, "SUCCEEDED")
                    assert exc_info.value.status_code == 409
                    assert exc_info.value.code == "ILLEGAL_TRANSITION"
                elif role not in allowed:
                    with pytest.raises(AppError) as exc_info:
                        evaluate_transition(from_status, to_status, role, "SUCCEEDED")
                    assert exc_info.value.status_code == 403
                    assert exc_info.value.code == "FORBIDDEN"
                else:
                    evaluate_transition(from_status, to_status, role, "SUCCEEDED")


@pytest.mark.parametrize("payment_status", ["PENDING", "REFUND_REQUIRED"])
def test_accept_requires_succeeded_payment(payment_status: PaymentStatus) -> None:
    with pytest.raises(AppError) as exc_info:
        evaluate_transition("PLACED", "ACCEPTED", "restaurant", payment_status)
    assert exc_info.value.status_code == 409
    assert exc_info.value.code == "PAYMENT_REQUIRED"


def test_total_and_request_hash_helpers() -> None:
    items = [OrderItem(name="Idli", quantity=3, unit_price=40)]
    assert compute_total(items) == 120
    assert compute_request_hash("abc", items, 12, 77) == compute_request_hash(
        "ABC", items, 12.0, 77.0
    )

    with pytest.raises(AppError) as exc_info:
        compute_total([OrderItem(name="Gold", quantity=100, unit_price=100_000_000)])
    assert exc_info.value.status_code == 400


async def _provision_actors(
    client: httpx.AsyncClient,
    *,
    riders: int = 2,
    restaurants: int = 2,
    customers: int = 2,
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


async def test_create_order_idempotency_and_conflicts(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision_actors(client, riders=1, restaurants=1, customers=1)
        cust_headers = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rest_id = actors["restaurants"][0]["id"]

        payload = {
            "restaurant_id": rest_id,
            "items": [
                {"name": "Masala Dosa", "quantity": 2, "unit_price": 180},
                {"name": "Filter Coffee", "quantity": 1, "unit_price": 60},
            ],
            "delivery": {"lat": 12.98, "lng": 77.60},
        }

        missing_key = await client.post("/api/orders", json=payload, headers=cust_headers)
        assert missing_key.status_code == 400
        assert missing_key.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

        first = await client.post(
            "/api/orders",
            json=payload,
            headers={**cust_headers, "Idempotency-Key": "ord-key-1"},
        )
        assert first.status_code == 201
        order = first.json()
        assert order["status"] == "PLACED"
        assert order["payment_status"] == "PENDING"
        assert order["total"] == 420
        assert first.headers["location"] == f"/api/orders/{order['id']}"

        replay = await client.post(
            "/api/orders",
            json=payload,
            headers={**cust_headers, "Idempotency-Key": "ord-key-1"},
        )
        assert replay.status_code == 200
        assert replay.json()["id"] == order["id"]
        assert replay.json()["total"] == 420

        mutated = {**payload, "items": [{"name": "Masala Dosa", "quantity": 1, "unit_price": 180}]}
        mismatch = await client.post(
            "/api/orders",
            json=mutated,
            headers={**cust_headers, "Idempotency-Key": "ord-key-1"},
        )
        assert mismatch.status_code == 422
        assert mismatch.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

        bad_rest_same_key = {
            **payload,
            "restaurant_id": "00000000-0000-0000-0000-000000000099",
        }
        mismatch_bad_rest = await client.post(
            "/api/orders",
            json=bad_rest_same_key,
            headers={**cust_headers, "Idempotency-Key": "ord-key-1"},
        )
        assert mismatch_bad_rest.status_code == 422

        unknown_rest = await client.post(
            "/api/orders",
            json=bad_rest_same_key,
            headers={**cust_headers, "Idempotency-Key": "ord-key-missing-rest"},
        )
        assert unknown_rest.status_code == 404
        assert unknown_rest.json()["error"]["code"] == "RESTAURANT_NOT_FOUND"

    async with db_pool.acquire() as conn:
        event_count = await conn.fetchval("SELECT count(*) FROM order_events")
        assert event_count == 1


async def test_50_concurrent_order_creates_with_same_key_yield_one_order(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision_actors(client, riders=0, restaurants=1, customers=1)
        headers = {
            "Authorization": f"Bearer {actors['customers'][0]['token']}",
            "Idempotency-Key": "burst-key-50",
        }
        payload = {
            "restaurant_id": actors["restaurants"][0]["id"],
            "items": [{"name": "Thali", "quantity": 1, "unit_price": 250}],
            "delivery": {"lat": 12.98, "lng": 77.60},
        }

        responses = await asyncio.gather(
            *(client.post("/api/orders", json=payload, headers=headers) for _ in range(50))
        )

        statuses = [r.status_code for r in responses]
        assert statuses.count(201) == 1
        assert statuses.count(200) == 49
        ids = {r.json()["id"] for r in responses}
        assert len(ids) == 1

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM orders") == 1
        assert await conn.fetchval("SELECT count(*) FROM order_events") == 1


async def test_order_lifecycle_authorization_and_side_effects(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    admin_email = "admin@example.com"
    admin_pw = secrets.token_urlsafe(12)
    async with app_client(
        eval_enabled=True,
        admin_email=admin_email,
        admin_password=admin_pw,
    ) as (_app, client):
        actors = await _provision_actors(client, riders=2, restaurants=2, customers=2)
        c1 = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        c2 = {"Authorization": f"Bearer {actors['customers'][1]['token']}"}
        r1 = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        r2 = {"Authorization": f"Bearer {actors['restaurants'][1]['token']}"}
        d1_id = actors["riders"][0]["id"]
        d1 = {"Authorization": f"Bearer {actors['riders'][0]['token']}"}
        d2 = {"Authorization": f"Bearer {actors['riders'][1]['token']}"}

        admin_login = await client.post(
            "/api/auth/login",
            json={"email": admin_email, "password": admin_pw},
        )
        assert admin_login.status_code == 200
        admin_h = {"Authorization": f"Bearer {admin_login.json()['token']}"}

        create_resp = await client.post(
            "/api/orders",
            json={
                "restaurant_id": actors["restaurants"][0]["id"],
                "items": [{"name": "Pulao", "quantity": 1, "unit_price": 300}],
                "delivery": {"lat": 12.98, "lng": 77.60},
            },
            headers={**c1, "Idempotency-Key": "lifecycle-1"},
        )
        assert create_resp.status_code == 201
        order_id = create_resp.json()["id"]

        # Unrelated actors cannot read or update the order.
        assert (await client.get(f"/api/orders/{order_id}", headers=c2)).status_code == 403
        assert (await client.get(f"/api/orders/{order_id}", headers=r2)).status_code == 403
        assert (await client.get(f"/api/orders/{order_id}", headers=d2)).status_code == 403
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "CANCELLED"},
                headers=c2,
            )
        ).status_code == 403

        # Cannot accept before payment succeeds.
        unpaid = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=r1,
        )
        assert unpaid.status_code == 409
        assert unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"

        # Simulate payment success (Phase 3 adds the signed webhook).
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'SUCCEEDED' WHERE id = $1::uuid",
                order_id,
            )

        # Skip PLACED -> READY is rejected with 409.
        skip = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=r1,
        )
        assert skip.status_code == 409

        # Admin cannot accept; only owning restaurant can.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "ACCEPTED"},
                headers=admin_h,
            )
        ).status_code == 403

        acc = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=r1,
        )
        assert acc.status_code == 200 and acc.json()["status"] == "ACCEPTED"

        # Customer cannot cancel after ACCEPTED.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "CANCELLED"},
                headers=c1,
            )
        ).status_code == 403

        # Repeat transition is rejected with 409.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "ACCEPTED"},
                headers=r1,
            )
        ).status_code == 409

        ready = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=r1,
        )
        assert ready.status_code == 200 and ready.json()["ready_at"] is not None

        async with db_pool.acquire() as conn:
            job_count = await conn.fetchval(
                "SELECT count(*) FROM jobs WHERE kind = 'dispatch' AND order_id = $1::uuid",
                order_id,
            )
            assert job_count == 1
            # Simulate assignment by Phase 5 dispatch.
            await conn.execute("UPDATE riders SET load = 1 WHERE id = $1::uuid", d1_id)
            await conn.execute(
                "UPDATE orders SET rider_id = $1::uuid WHERE id = $2::uuid",
                d1_id,
                order_id,
            )

        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "PICKED_UP"},
                headers=d2,
            )
        ).status_code == 403

        picked = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=d1,
        )
        assert picked.status_code == 200 and picked.json()["status"] == "PICKED_UP"

        # Cannot cancel after PICKED_UP.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "CANCELLED"},
                headers=admin_h,
            )
        ).status_code == 409

        delivered = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=d1,
        )
        assert delivered.status_code == 200 and delivered.json()["status"] == "DELIVERED"

        async with db_pool.acquire() as conn:
            rider_load = await conn.fetchval(
                "SELECT load FROM riders WHERE id = $1::uuid",
                d1_id,
            )
            assert rider_load == 0


async def test_cancel_ready_order_frees_pending_offer_and_deletes_job(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        actors = await _provision_actors(client, riders=1, restaurants=1, customers=1)
        c1 = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        r1 = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        rider_id = actors["riders"][0]["id"]

        order_id = (
            await client.post(
                "/api/orders",
                json={
                    "restaurant_id": actors["restaurants"][0]["id"],
                    "items": [{"name": "Noodles", "quantity": 1, "unit_price": 200}],
                    "delivery": {"lat": 12.98, "lng": 77.60},
                },
                headers={**c1, "Idempotency-Key": "cancel-offer-1"},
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
            headers=r1,
        )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=r1,
        )

        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE riders SET load = 1 WHERE id = $1::uuid", rider_id)
            await conn.execute(
                """
                INSERT INTO offers (order_id, rider_id, status, expires_at)
                VALUES ($1::uuid, $2::uuid, 'PENDING', now() + interval '30 seconds')
                """,
                order_id,
                rider_id,
            )

        cancelled = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "CANCELLED"},
            headers=r1,
        )
        assert cancelled.status_code == 200
        assert cancelled.json()["status"] == "CANCELLED"

        async with db_pool.acquire() as conn:
            offer_status = await conn.fetchval(
                "SELECT status FROM offers WHERE order_id = $1::uuid",
                order_id,
            )
            rider_load = await conn.fetchval(
                "SELECT load FROM riders WHERE id = $1::uuid",
                rider_id,
            )
            job_count = await conn.fetchval(
                "SELECT count(*) FROM jobs WHERE order_id = $1::uuid",
                order_id,
            )
            assert offer_status == "CANCELLED"
            assert rider_load == 0
            assert job_count == 0
