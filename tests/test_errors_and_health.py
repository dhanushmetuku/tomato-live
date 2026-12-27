"""Tests for unified error envelope, OpenAPI docs, root redirect, and /healthz."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from app.api.routes import health as health_routes
from app.infra.redis_client import (
    WORKER_HEARTBEAT_KEY,
    WORKER_HEARTBEAT_TTL_SECONDS,
    clear_worker_heartbeat,
    record_worker_heartbeat,
)
from app.worker.main import _run_heartbeat_loop

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


def _assert_error_shape(body: dict[str, Any], expected_code: str | None = None) -> None:
    assert "error" in body
    assert "request_id" in body
    assert isinstance(body["request_id"], str) and body["request_id"]
    err = body["error"]
    assert set(err.keys()) >= {"code", "message", "details"}
    if expected_code is not None:
        assert err["code"] == expected_code


async def test_root_redirects_to_docs(app_client: AppClientFactory) -> None:
    async with app_client() as (_app, client):
        resp = await client.get("/", follow_redirects=False)
        assert resp.status_code in (302, 307)
        assert resp.headers["location"] == "/docs"

        docs_resp = await client.get("/docs")
        assert docs_resp.status_code == 200
        assert "swagger" in docs_resp.text.lower() or "openapi" in docs_resp.text.lower()


async def test_unknown_route_uses_standard_error_shape(app_client: AppClientFactory) -> None:
    async with app_client() as (_app, client):
        resp = await client.get("/api/does-not-exist")
        assert resp.status_code == 404
        body = resp.json()
        _assert_error_shape(body, "NOT_FOUND")
        assert resp.headers["x-request-id"] == body["request_id"]


async def test_validation_error_returns_400_not_422(app_client: AppClientFactory) -> None:
    async with app_client() as (_app, client):
        resp = await client.post("/api/auth/login", json={"email": "not-an-email"})
        assert resp.status_code == 400
        body = resp.json()
        _assert_error_shape(body, "VALIDATION_ERROR")
        assert body["error"]["details"]["errors"]


async def test_healthz_ok_with_real_postgres_and_redis(app_client: AppClientFactory) -> None:
    async with app_client() as (app, client):
        assert await record_worker_heartbeat(app.state.redis) is True
        resp = await client.get("/healthz")
        assert resp.status_code == 200
        assert resp.json() == {
            "status": "ok",
            "checks": {"postgres": "ok", "redis": "ok", "worker": "ok"},
        }


async def test_healthz_returns_503_when_worker_heartbeat_missing(
    app_client: AppClientFactory,
) -> None:
    async with app_client() as (_app, client):
        resp = await client.get("/healthz")
        assert resp.status_code == 503
        assert resp.headers.get("retry-after") == "5"
        body = resp.json()
        _assert_error_shape(body, "DEPENDENCY_UNAVAILABLE")
        assert body["error"]["details"]["checks"] == {
            "postgres": "ok",
            "redis": "ok",
            "worker": "error",
        }


async def test_worker_heartbeat_loop_writes_ttl_and_clear_removes(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    stop_event = asyncio.Event()
    task = asyncio.create_task(_run_heartbeat_loop(db_pool, redis_client, stop_event))
    try:
        for _ in range(20):
            if await redis_client.exists(WORKER_HEARTBEAT_KEY):
                break
            await asyncio.sleep(0.05)
        ttl = await redis_client.ttl(WORKER_HEARTBEAT_KEY)
        assert 0 < ttl <= WORKER_HEARTBEAT_TTL_SECONDS

        async with app_client() as (_app, client):
            ok_resp = await client.get("/healthz")
            assert ok_resp.status_code == 200
            assert ok_resp.json()["checks"]["worker"] == "ok"

            await clear_worker_heartbeat(redis_client)
            err_resp = await client.get("/healthz")
            assert err_resp.status_code == 503
            assert err_resp.json()["error"]["details"]["checks"]["worker"] == "error"
    finally:
        stop_event.set()
        await asyncio.wait_for(task, timeout=5.0)


async def test_healthz_returns_503_with_retry_after_when_redis_down(
    app_client: AppClientFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _fail_redis(_redis: object) -> bool:
        return False

    monkeypatch.setattr(health_routes, "check_redis_health", _fail_redis)

    async with app_client() as (_app, client):
        resp = await client.get("/healthz")
        assert resp.status_code == 503
        assert resp.headers.get("retry-after") == "5"
        body = resp.json()
        _assert_error_shape(body, "DEPENDENCY_UNAVAILABLE")
        assert body["error"]["details"]["checks"] == {
            "postgres": "ok",
            "redis": "error",
            "worker": "error",
        }


async def test_unexpected_exception_preserves_error_shape_and_request_id(
    app_client: AppClientFactory,
) -> None:
    async with app_client() as (app, client):

        @app.get("/_test_boom")
        async def _boom() -> None:
            raise RuntimeError("boom")

        resp = await client.get("/_test_boom", headers={"X-Request-ID": "req-500-check"})
        assert resp.status_code == 500
        body = resp.json()
        _assert_error_shape(body, "INTERNAL_ERROR")
        assert body["request_id"] == "req-500-check"
        assert resp.headers["x-request-id"] == "req-500-check"


async def test_pool_acquire_timeout_returns_503_with_retry_after(
    app_client: AppClientFactory,
) -> None:
    """Exhausted DB pool must fail fast with 503, Retry-After, and ErrorResponse."""
    async with app_client(
        db_pool_min_size=1,
        db_pool_max_size=1,
        db_pool_acquire_timeout_ms=150,
    ) as (app, client):
        async with app.state.db_pool.acquire():
            resp = await asyncio.wait_for(
                client.post(
                    "/api/auth/login",
                    json={"email": "busy@example.com", "password": "not-used-password"},
                ),
                timeout=2.0,
            )
        assert resp.status_code == 503
        assert resp.headers.get("retry-after") == "5"
        body = resp.json()
        _assert_error_shape(body, "DEPENDENCY_UNAVAILABLE")
