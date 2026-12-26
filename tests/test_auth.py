"""Tests for registration, login, Argon2id hashing, and JWT verification."""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta

import asyncpg
import httpx
import jwt
from fastapi import FastAPI

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


async def test_register_and_login_roles(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    pw = secrets.token_urlsafe(12)
    async with app_client() as (_app, client):
        cust = await client.post(
            "/api/auth/register",
            json={"email": "Customer@Example.com", "password": pw, "role": "customer"},
        )
        assert cust.status_code == 201
        cust_body = cust.json()
        assert cust_body["user"]["role"] == "customer"
        assert cust_body["user"]["email"] == "customer@example.com"
        assert cust_body["user"]["actor_id"] == cust_body["user"]["id"]
        assert "password_hash" not in cust_body["user"]

        rest = await client.post(
            "/api/auth/register",
            json={
                "email": "kitchen@example.com",
                "password": pw,
                "role": "restaurant",
                "restaurant_name": "Biryani House",
                "lat": 12.9716,
                "lng": 77.5946,
            },
        )
        assert rest.status_code == 201
        rest_body = rest.json()
        assert rest_body["user"]["role"] == "restaurant"
        assert rest_body["user"]["actor_id"] != rest_body["user"]["id"]

        rider = await client.post(
            "/api/auth/register",
            json={"email": "rider@example.com", "password": pw, "role": "rider", "capacity": 3},
        )
        assert rider.status_code == 201
        rider_body = rider.json()
        assert rider_body["user"]["role"] == "rider"
        assert rider_body["user"]["capacity"] == 3

        login = await client.post(
            "/api/auth/login",
            json={"email": "customer@example.com", "password": pw},
        )
        assert login.status_code == 200
        token = login.json()["token"]

        me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
        assert me.status_code == 200
        assert me.json()["id"] == cust_body["user"]["id"]

    async with db_pool.acquire() as conn:
        stored_hash = await conn.fetchval(
            "SELECT password_hash FROM users WHERE email = $1",
            "customer@example.com",
        )
        assert isinstance(stored_hash, str) and stored_hash.startswith("$argon2id$")


async def test_admin_self_register_forbidden(app_client: AppClientFactory) -> None:
    async with app_client() as (_app, client):
        resp = await client.post(
            "/api/auth/register",
            json={
                "email": "admin@example.com",
                "password": secrets.token_urlsafe(12),
                "role": "admin",
            },
        )
        assert resp.status_code == 403
        assert resp.json()["error"]["code"] == "FORBIDDEN"


async def test_duplicate_email_case_insensitive_conflict(app_client: AppClientFactory) -> None:
    pw = secrets.token_urlsafe(12)
    async with app_client() as (_app, client):
        first = await client.post(
            "/api/auth/register",
            json={"email": "Dup@Example.com", "password": pw, "role": "customer"},
        )
        assert first.status_code == 201

        second = await client.post(
            "/api/auth/register",
            json={"email": "dup@example.com", "password": pw, "role": "customer"},
        )
        assert second.status_code == 409
        assert second.json()["error"]["code"] == "EMAIL_ALREADY_EXISTS"


async def test_restaurant_requires_coordinates(app_client: AppClientFactory) -> None:
    async with app_client() as (_app, client):
        resp = await client.post(
            "/api/auth/register",
            json={
                "email": "noloc@example.com",
                "password": secrets.token_urlsafe(12),
                "role": "restaurant",
            },
        )
        assert resp.status_code == 400
        assert resp.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_bad_credentials_and_tokens_return_401(
    app_client: AppClientFactory,
    jwt_secret: str,
) -> None:
    pw = secrets.token_urlsafe(12)
    async with app_client() as (_app, client):
        await client.post(
            "/api/auth/register",
            json={"email": "alice@example.com", "password": pw, "role": "customer"},
        )

        wrong_pw = await client.post(
            "/api/auth/login",
            json={"email": "alice@example.com", "password": "wrong-password"},
        )
        assert wrong_pw.status_code == 401
        assert wrong_pw.json()["error"]["code"] == "INVALID_CREDENTIALS"

        missing_user = await client.post(
            "/api/auth/login",
            json={"email": "nobody@example.com", "password": pw},
        )
        assert missing_user.status_code == 401
        assert missing_user.json()["error"]["code"] == "INVALID_CREDENTIALS"

        missing_auth = await client.get("/api/auth/me")
        assert missing_auth.status_code == 401
        assert missing_auth.json()["error"]["code"] == "UNAUTHORIZED"

        bad_sig = jwt.encode(
            {
                "sub": "00000000-0000-0000-0000-000000000001",
                "role": "customer",
                "actor_id": "00000000-0000-0000-0000-000000000001",
                "iat": int(datetime.now(UTC).timestamp()),
                "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
            },
            "different-signing-key",
            algorithm="HS256",
        )
        bad_resp = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {bad_sig}"})
        assert bad_resp.status_code == 401
        assert bad_resp.json()["error"]["code"] == "INVALID_TOKEN"

        expired = jwt.encode(
            {
                "sub": "00000000-0000-0000-0000-000000000001",
                "role": "customer",
                "actor_id": "00000000-0000-0000-0000-000000000001",
                "iat": int((datetime.now(UTC) - timedelta(hours=2)).timestamp()),
                "exp": int((datetime.now(UTC) - timedelta(hours=1)).timestamp()),
            },
            jwt_secret,
            algorithm="HS256",
        )
        exp_resp = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {expired}"})
        assert exp_resp.status_code == 401
        assert exp_resp.json()["error"]["code"] == "TOKEN_EXPIRED"


async def test_seed_demo_actors_idempotent(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    cust_pw = secrets.token_urlsafe(12)
    rest_pw = secrets.token_urlsafe(12)
    rider_pw = secrets.token_urlsafe(12)
    async with app_client(
        seed_demo=True,
        demo_customer_password=cust_pw,
        demo_restaurant_password=rest_pw,
        demo_rider_password=rider_pw,
    ) as (_app, client):
        for email, pw, expected_role in (
            ("customer@demo.example.com", cust_pw, "customer"),
            ("restaurant@demo.example.com", rest_pw, "restaurant"),
            ("rider@demo.example.com", rider_pw, "rider"),
        ):
            resp = await client.post("/api/auth/login", json={"email": email, "password": pw})
            assert resp.status_code == 200
            assert resp.json()["user"]["role"] == expected_role

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM users") == 3
