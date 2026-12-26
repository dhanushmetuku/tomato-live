"""Authentication routes: register, login, and profile."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends, Request, status
from redis.asyncio import Redis

from app.api.deps import get_current_actor, get_db_pool, get_redis, get_settings
from app.api.models import (
    ERROR_RESPONSES,
    AuthResponse,
    LoginRequest,
    RegisterRequest,
    UserProfileResponse,
)
from app.config import Settings
from app.domain.auth import get_user_profile, login_user, register_user
from app.infra.rate_limit import enforce_rate_limit
from app.infra.security import TokenClaims

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post(
    "/register",
    response_model=AuthResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        400: ERROR_RESPONSES[400],
        403: ERROR_RESPONSES[403],
        409: ERROR_RESPONSES[409],
    },
    summary="Register a customer, restaurant, or rider account",
)
async def register(
    body: RegisterRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    settings: Settings = Depends(get_settings),
) -> AuthResponse:
    """Create a new non-admin user and return a bearer JWT."""
    result = await register_user(
        pool,
        settings,
        email=str(body.email),
        password=body.password,
        role=body.role,
        restaurant_name=body.restaurant_name,
        lat=body.lat,
        lng=body.lng,
        prep_minutes=body.prep_minutes,
        capacity=body.capacity,
    )
    return AuthResponse(
        token=result.token,
        token_type=result.token_type,
        user=UserProfileResponse(
            id=result.user.id,
            email=result.user.email,
            role=result.user.role,
            actor_id=result.user.actor_id,
            capacity=result.user.capacity,
            restaurant_name=result.user.restaurant_name,
        ),
    )


@router.post(
    "/login",
    response_model=AuthResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        429: ERROR_RESPONSES[429],
    },
    summary="Authenticate with email and password",
)
async def login(
    request: Request,
    body: LoginRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> AuthResponse:
    """Verify credentials and return a bearer JWT."""
    client_ip = request.client.host if request.client is not None else "unknown"
    normalized_email = str(body.email).strip().lower()
    await enforce_rate_limit(
        redis,
        enabled=settings.rate_limit_enabled,
        key=f"rl:login:ip:{client_ip}",
        limit=settings.rate_limit_login_per_min,
        window_seconds=60,
    )
    await enforce_rate_limit(
        redis,
        enabled=settings.rate_limit_enabled,
        key=f"rl:login:email:{normalized_email}",
        limit=settings.rate_limit_login_per_min,
        window_seconds=60,
    )
    result = await login_user(
        pool,
        settings,
        email=str(body.email),
        password=body.password,
    )
    return AuthResponse(
        token=result.token,
        token_type=result.token_type,
        user=UserProfileResponse(
            id=result.user.id,
            email=result.user.email,
            role=result.user.role,
            actor_id=result.user.actor_id,
            capacity=result.user.capacity,
            restaurant_name=result.user.restaurant_name,
        ),
    )


@router.get(
    "/me",
    response_model=UserProfileResponse,
    responses={401: ERROR_RESPONSES[401]},
    summary="Get the authenticated user profile",
)
async def me(
    actor: TokenClaims = Depends(get_current_actor),
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> UserProfileResponse:
    """Return the authenticated account's role and domain actor id."""
    profile = await get_user_profile(pool, actor.user_id)
    return UserProfileResponse(
        id=profile.id,
        email=profile.email,
        role=profile.role,
        actor_id=profile.actor_id,
        capacity=profile.capacity,
        restaurant_name=profile.restaurant_name,
    )
