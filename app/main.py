"""FastAPI application factory and process entrypoint."""

from __future__ import annotations

import logging
import re
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import RedirectResponse

from app.api.routes import admin, auth, health, orders, payments, riders, support
from app.api.routes import eval as eval_routes
from app.config import Settings, load_settings
from app.domain.auth import seed_admin_if_configured, seed_demo_actors
from app.errors import register_exception_handlers
from app.infra.db import create_pool
from app.infra.redis_client import create_redis
from app.logging_config import configure_logging, request_id_var

logger = logging.getLogger(__name__)
_SAFE_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def _resolve_request_id(raw_value: str | None) -> str:
    if raw_value and _SAFE_REQUEST_ID_RE.match(raw_value):
        return raw_value
    return uuid.uuid4().hex


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build and configure the Tomato Live FastAPI application."""
    app_settings = settings or load_settings()
    configure_logging(app_settings.log_level)

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        fastapi_app.state.settings = app_settings
        pool = await create_pool(app_settings)
        redis = create_redis(app_settings)
        fastapi_app.state.db_pool = pool
        fastapi_app.state.redis = redis

        try:
            await seed_admin_if_configured(pool, app_settings)
            await seed_demo_actors(pool, app_settings)
            logger.info("API startup complete", extra={"env": app_settings.app_env})
            yield
        finally:
            await redis.aclose()
            await pool.close()
            logger.info("API shutdown complete")

    fastapi_app = FastAPI(
        title="Tomato Live API",
        version="0.1.0",
        description=(
            "Order dispatch and live tracking backend. "
            "Concurrency guarantees are enforced in PostgreSQL transactions and constraints."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )
    fastapi_app.state.settings = app_settings

    register_exception_handlers(fastapi_app)

    @fastapi_app.middleware("http")
    async def request_context_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        req_id = _resolve_request_id(request.headers.get("X-Request-ID"))
        request.state.request_id = req_id
        token = request_id_var.set(req_id)
        started = time.perf_counter()
        try:
            response = await call_next(request)
        finally:
            duration_ms = round((time.perf_counter() - started) * 1000.0, 2)
            request_id_var.reset(token)

        response.headers["X-Request-ID"] = req_id
        logger.info(
            "http_request",
            extra={
                "request_id": req_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        return response

    @fastapi_app.get("/", include_in_schema=False)
    async def root_redirect() -> RedirectResponse:
        return RedirectResponse(url="/docs", status_code=307)

    fastapi_app.include_router(health.router)
    fastapi_app.include_router(auth.router)
    fastapi_app.include_router(orders.router)
    fastapi_app.include_router(payments.router)
    fastapi_app.include_router(riders.router)
    fastapi_app.include_router(support.router)
    fastapi_app.include_router(admin.router)
    fastapi_app.include_router(eval_routes.router)

    return fastapi_app


def __getattr__(name: str) -> FastAPI:
    # Lazily build the default ASGI app so test imports do not require env vars at import time.
    if name == "app":
        return create_app()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
