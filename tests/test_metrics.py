"""Tests for GET /api/admin/metrics."""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator, Callable

import httpx
from fastapi import FastAPI

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


async def test_admin_metrics_auth_and_counts(app_client: AppClientFactory) -> None:
    admin_email = "metrics-admin@example.com"
    admin_pw = secrets.token_urlsafe(12)
    async with app_client(
        eval_enabled=True,
        admin_email=admin_email,
        admin_password=admin_pw,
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
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rider = actors["riders"][0]
        rider_h = {"Authorization": f"Bearer {rider['token']}"}

        assert (await client.get("/api/admin/metrics", headers=cust_h)).status_code == 403

        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946},
            headers=rider_h,
        )
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": actors["restaurants"][0]["id"],
                "items": [{"name": "Idli", "quantity": 2, "unit_price": 50}],
                "delivery": {"lat": 12.98, "lng": 77.60},
            },
            headers={**cust_h, "Idempotency-Key": f"met-{secrets.token_hex(4)}"},
        )

        admin_token = (
            await client.post(
                "/api/auth/login",
                json={"email": admin_email, "password": admin_pw},
            )
        ).json()["token"]
        resp = await client.get(
            "/api/admin/metrics",
            headers={"Authorization": f"Bearer {admin_token}"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["online_riders"] == 1
        assert body["total_riders"] == 2
        assert body["free_rider_slots"] == 2
        assert body["queue_depth"] == 0
        assert body["offers_pending"] == 0
        assert body["offers_accepted"] == 0
        assert body["offers_expired"] == 0
        assert body["orders_by_status"]["PLACED"] == 1
