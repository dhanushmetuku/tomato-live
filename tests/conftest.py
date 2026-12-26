"""Shared fixtures for tests against real PostgreSQL 16 and Redis 7."""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from redis.asyncio import Redis

from app.config import Settings
from app.infra.db import run_migrations
from app.main import create_app


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(
            f"Missing {name}. Point tests at a dedicated PostgreSQL 16 / Redis 7 instance "
            f"(see README.md)."
        )
    return value


@pytest.fixture(scope="session")
def database_url() -> str:
    return os.environ.get("TEST_DATABASE_URL", "").strip() or _require_env("DATABASE_URL")


@pytest.fixture(scope="session")
def redis_url() -> str:
    return os.environ.get("TEST_REDIS_URL", "").strip() or _require_env("REDIS_URL")


@pytest.fixture(scope="session")
def jwt_secret() -> str:
    return secrets.token_urlsafe(32)


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def migrated_db(database_url: str) -> None:
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    await run_migrations(database_url, migrations_dir)


@pytest_asyncio.fixture
async def db_pool(database_url: str, migrated_db: None) -> AsyncIterator[asyncpg.Pool]:
    pool = await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=10)
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                TRUNCATE TABLE
                    payment_events,
                    jobs,
                    offers,
                    order_events,
                    orders,
                    riders,
                    restaurants,
                    users
                RESTART IDENTITY CASCADE
                """
            )
        yield pool
    finally:
        await pool.close()


@pytest_asyncio.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(redis_url, decode_responses=True)
    try:
        await client.flushdb()
        yield client
    finally:
        await client.aclose()


@pytest.fixture
def make_settings(database_url: str, redis_url: str, jwt_secret: str) -> Callable[..., Settings]:
    def _factory(**overrides: object) -> Settings:
        base: dict[str, object] = {
            "app_env": "test",
            "log_level": "WARNING",
            "database_url": database_url,
            "redis_url": redis_url,
            "jwt_secret": jwt_secret,
            "eval_enabled": False,
            "seed_demo": False,
        }
        base.update(overrides)
        return Settings(**base)  # type: ignore[arg-type]

    return _factory


@pytest.fixture
def app_client(
    make_settings: Callable[..., Settings],
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]:
    @asynccontextmanager
    async def _open(**overrides: object) -> AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]:
        settings = make_settings(**overrides)
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                yield app, client

    return _open
