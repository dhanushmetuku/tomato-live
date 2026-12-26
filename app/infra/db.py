"""PostgreSQL 16 pool, health check, and migration runner using asyncpg."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TypeVar

import asyncpg

from app.config import Settings

logger = logging.getLogger(__name__)

_MIGRATION_ADVISORY_LOCK_KEY = 726492011
_T = TypeVar("_T")


async def run_with_tx_retry(
    pool: asyncpg.Pool,
    operation: Callable[[asyncpg.Connection], Awaitable[_T]],
    *,
    max_attempts: int = 3,
) -> _T:
    """Execute a transactional DB operation, retrying transient deadlock/serialization errors."""
    for attempt in range(1, max_attempts + 1):
        try:
            async with pool.acquire() as conn, conn.transaction():
                return await operation(conn)
        except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
            if attempt >= max_attempts:
                raise
            logger.warning("Retrying transaction after conflict", extra={"attempt": attempt})
            await asyncio.sleep(0.02 * attempt)
    raise AssertionError("Unreachable")


async def create_pool(settings: Settings) -> asyncpg.Pool:
    """Create a bounded asyncpg connection pool with statement and lock timeouts."""
    return await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=settings.db_statement_timeout_ms / 1000.0,
        server_settings={
            "statement_timeout": str(settings.db_statement_timeout_ms),
            "lock_timeout": str(settings.db_lock_timeout_ms),
            "timezone": "UTC",
        },
    )


async def check_db_health(pool: asyncpg.Pool) -> bool:
    """Return True if PostgreSQL answers SELECT 1 within 2 seconds."""
    try:
        async with pool.acquire(timeout=2.0) as conn:
            result = await conn.fetchval("SELECT 1", timeout=2.0)
        return bool(result == 1)
    except Exception:
        logger.warning("PostgreSQL health check failed", exc_info=True)
        return False


async def run_migrations(database_url: str, migrations_dir: Path) -> list[str]:
    """Apply pending SQL migrations once in sorted filename order."""
    sql_files = sorted(migrations_dir.glob("*.sql"))
    applied: list[str] = []

    conn = await asyncpg.connect(dsn=database_url)
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_ADVISORY_LOCK_KEY)
        try:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            rows = await conn.fetch("SELECT version FROM schema_migrations")
            already_applied = {row["version"] for row in rows}

            for sql_file in sql_files:
                version = sql_file.name
                if version in already_applied:
                    continue
                sql = sql_file.read_text(encoding="utf-8")
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations (version) VALUES ($1)",
                        version,
                    )
                applied.append(version)
                logger.info("Applied migration", extra={"migration": version})
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_ADVISORY_LOCK_KEY)
    finally:
        await conn.close()

    return applied
