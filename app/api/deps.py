"""FastAPI dependency providers for settings, clients, and JWT authorization."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import asyncpg
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis

from app.config import Settings
from app.errors import AppError
from app.infra.security import Role, TokenClaims, decode_access_token

_bearer_scheme = HTTPBearer(auto_error=False)


async def get_settings(request: Request) -> Settings:
    """Return application settings attached during lifespan."""
    return request.app.state.settings  # type: ignore[no-any-return]


async def get_db_pool(request: Request) -> asyncpg.Pool:
    """Return the shared asyncpg pool attached during lifespan."""
    return request.app.state.db_pool  # type: ignore[no-any-return]


async def get_redis(request: Request) -> Redis:
    """Return the shared async Redis client attached during lifespan."""
    return request.app.state.redis  # type: ignore[no-any-return]


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
    settings: Settings = Depends(get_settings),
) -> TokenClaims:
    """Extract and verify a bearer JWT, returning 401 when missing or invalid."""
    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise AppError(401, "UNAUTHORIZED", "Missing bearer authentication token")
    return decode_access_token(credentials.credentials, settings.jwt_secret)


def require_roles(*allowed_roles: Role) -> Callable[[TokenClaims], Awaitable[TokenClaims]]:
    """Build a FastAPI dependency enforcing membership in allowed_roles."""
    allowed = frozenset(allowed_roles)

    async def _check_role(actor: TokenClaims = Depends(get_current_actor)) -> TokenClaims:
        if actor.role not in allowed:
            raise AppError(403, "FORBIDDEN", "Insufficient role for this operation")
        return actor

    return _check_role
