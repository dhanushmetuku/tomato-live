"""Verify PostgreSQL 16 schema constraints and partial unique indexes directly."""

from __future__ import annotations

import uuid

import asyncpg
import pytest


async def _insert_fixtures(
    conn: asyncpg.Connection,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    cust_id = await conn.fetchval(
        "INSERT INTO users (role, email, password_hash) VALUES ('customer', $1, 'h') RETURNING id",
        f"c-{uuid.uuid4().hex}@test.local",
    )
    rest_uid = await conn.fetchval(
        """
        INSERT INTO users (role, email, password_hash)
        VALUES ('restaurant', $1, 'h')
        RETURNING id
        """,
        f"r-{uuid.uuid4().hex}@test.local",
    )
    rest_id = await conn.fetchval(
        """
        INSERT INTO restaurants (user_id, name, lat, lng, prep_minutes)
        VALUES ($1, 'Kitchen', 12.97, 77.59, 10)
        RETURNING id
        """,
        rest_uid,
    )
    rider_uid = await conn.fetchval(
        "INSERT INTO users (role, email, password_hash) VALUES ('rider', $1, 'h') RETURNING id",
        f"d-{uuid.uuid4().hex}@test.local",
    )
    rider_id = await conn.fetchval(
        "INSERT INTO riders (user_id, capacity, load) VALUES ($1, 2, 0) RETURNING id",
        rider_uid,
    )
    order_id = await conn.fetchval(
        """
        INSERT INTO orders (
            customer_id, restaurant_id, status, payment_status,
            total, drop_lat, drop_lng, idempotency_key, request_hash
        )
        VALUES ($1, $2, 'READY', 'SUCCEEDED', 500, 12.98, 77.60, 'key-1', 'hash-1')
        RETURNING id
        """,
        cust_id,
        rest_id,
    )
    return cust_id, rest_id, rider_id, order_id


async def test_riders_load_check_constraints(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        _cust_id, _rest_id, rider_id, _order_id = await _insert_fixtures(conn)

        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute("UPDATE riders SET load = -1 WHERE id = $1", rider_id)

        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute("UPDATE riders SET load = 3 WHERE id = $1", rider_id)


async def test_orders_idempotency_unique_constraint(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        cust_id, rest_id, _rider_id, _order_id = await _insert_fixtures(conn)

        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                """
                INSERT INTO orders (
                    customer_id, restaurant_id, status, payment_status,
                    total, drop_lat, drop_lng, idempotency_key, request_hash
                )
                VALUES ($1, $2, 'PLACED', 'PENDING', 500, 12.98, 77.60, 'key-1', 'hash-2')
                """,
                cust_id,
                rest_id,
            )


async def test_one_live_offer_per_order_partial_index(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        _cust_id, _rest_id, rider_id, order_id = await _insert_fixtures(conn)

        first_id = await conn.fetchval(
            """
            INSERT INTO offers (order_id, rider_id, status, expires_at)
            VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
            RETURNING id
            """,
            order_id,
            rider_id,
        )

        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                """
                INSERT INTO offers (order_id, rider_id, status, expires_at)
                VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
                """,
                order_id,
                rider_id,
            )

        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                """
                INSERT INTO offers (order_id, rider_id, status, expires_at)
                VALUES ($1, $2, 'ACCEPTED', now() + interval '30 seconds')
                """,
                order_id,
                rider_id,
            )

        # Once expired, a new pending offer is permitted for the same order.
        await conn.execute("UPDATE offers SET status = 'EXPIRED' WHERE id = $1", first_id)
        await conn.execute(
            """
            INSERT INTO offers (order_id, rider_id, status, expires_at)
            VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
            """,
            order_id,
            rider_id,
        )
