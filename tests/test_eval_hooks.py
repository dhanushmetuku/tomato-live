"""Tests for POST /api/eval/actors test hook contract."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable

import asyncpg
import httpx
from fastapi import FastAPI
from redis.asyncio import Redis

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


async def test_eval_endpoint_disabled_returns_404(app_client: AppClientFactory) -> None:
    async with app_client(eval_enabled=False) as (_app, client):
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        assert resp.status_code == 404
        assert resp.json()["error"]["code"] == "NOT_FOUND"


async def test_eval_actors_contract_and_offline_riders(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": 3,
                "restaurants": 2,
                "customers": 4,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert set(body.keys()) == {"riders", "restaurants", "customers"}
        assert len(body["riders"]) == 3
        assert len(body["restaurants"]) == 2
        assert len(body["customers"]) == 4

        rider = body["riders"][0]
        assert set(rider.keys()) == {"id", "token", "capacity"}
        assert rider["capacity"] == 2

        rest = body["restaurants"][0]
        assert set(rest.keys()) == {"id", "token"}

        cust = body["customers"][0]
        assert set(cust.keys()) == {"id", "token"}

        me_rider = await client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert me_rider.status_code == 200
        assert me_rider.json()["role"] == "rider"
        assert me_rider.json()["actor_id"] == rider["id"]

        me_rest = await client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        assert me_rest.status_code == 200
        assert me_rest.json()["role"] == "restaurant"
        assert me_rest.json()["actor_id"] == rest["id"]

        me_cust = await client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert me_cust.status_code == 200
        assert me_cust.json()["role"] == "customer"
        assert me_cust.json()["actor_id"] == cust["id"]

        # Eval accounts must never authenticate with passwords.
        login_attempt = await client.post(
            "/api/auth/login",
            json={"email": me_cust.json()["email"], "password": "!eval-token-only"},
        )
        assert login_attempt.status_code == 401

    assert await redis_client.zcard("riders:geo") == 0
    assert await redis_client.zcard("riders:seen") == 0

    async with db_pool.acquire() as conn:
        loads = await conn.fetch("SELECT capacity, load FROM riders")
        assert len(loads) == 3
        assert all(row["capacity"] == 2 and row["load"] == 0 for row in loads)


async def test_eval_actors_enforces_cap_1000(app_client: AppClientFactory) -> None:
    async with app_client(eval_enabled=True) as (_app, client):
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": 1001,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        assert resp.status_code == 400
        assert resp.json()["error"]["code"] == "VALIDATION_ERROR"
