"""FastAPI application factory and process entrypoint."""

from __future__ import annotations

import logging
import re
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.openapi.utils import get_openapi
from fastapi.responses import RedirectResponse

from app.api.models import ErrorResponse, PaymentWebhookRequest
from app.api.routes import admin, auth, health, orders, payments, riders, support
from app.api.routes import eval as eval_routes
from app.config import Settings, load_settings
from app.domain.auth import seed_admin_if_configured, seed_demo_actors
from app.errors import register_exception_handlers
from app.infra.db import close_pool, create_pool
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
            await close_pool(pool)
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
        # Skip repetitive 200 readiness probe logs to cut idle I/O and CPU overhead.
        if not (request.url.path == "/healthz" and response.status_code == 200):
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

    def custom_openapi() -> dict[str, Any]:
        if fastapi_app.openapi_schema is not None:
            return fastapi_app.openapi_schema
        schema = get_openapi(
            title=fastapi_app.title,
            version=fastapi_app.version,
            description=fastapi_app.description,
            routes=fastapi_app.routes,
        )
        components_schemas = schema.setdefault("components", {}).setdefault("schemas", {})

        # Document webhook request schema without parsing JSON before raw-body HMAC verification.
        webhook_schema = PaymentWebhookRequest.model_json_schema(
            ref_template="#/components/schemas/{model}"
        )
        webhook_defs = webhook_schema.pop("$defs", {})
        for def_name, def_schema in webhook_defs.items():
            components_schemas[def_name] = def_schema
        components_schemas["PaymentWebhookRequest"] = webhook_schema

        if "ErrorResponse" not in components_schemas:
            components_schemas["ErrorResponse"] = ErrorResponse.model_json_schema(
                ref_template="#/components/schemas/{model}"
            )

        # Remove FastAPI's auto-generated 422 HTTPValidationError; validation returns 400.
        for path_item in schema.get("paths", {}).values():
            for operation in path_item.values():
                if not isinstance(operation, dict):
                    continue
                responses = operation.get("responses", {})
                resp_422 = responses.get("422")
                if isinstance(resp_422, dict):
                    ref = (
                        resp_422.get("content", {})
                        .get("application/json", {})
                        .get("schema", {})
                        .get("$ref", "")
                    )
                    if ref.endswith("/HTTPValidationError"):
                        responses.pop("422", None)
                        responses.setdefault(
                            "400",
                            {
                                "description": "Invalid input or missing required header",
                                "content": {
                                    "application/json": {
                                        "schema": {"$ref": "#/components/schemas/ErrorResponse"}
                                    }
                                },
                            },
                        )

        components_schemas.pop("HTTPValidationError", None)
        components_schemas.pop("ValidationError", None)

        # Mark Idempotency-Key required in docs while keeping runtime 400 MISSING_IDEMPOTENCY_KEY.
        orders_post = schema.get("paths", {}).get("/api/orders", {}).get("post", {})
        for param in orders_post.get("parameters", []):
            if param.get("in") == "header" and param.get("name") == "Idempotency-Key":
                param["required"] = True
                param["schema"] = {"type": "string", "title": "Idempotency-Key"}

        fastapi_app.openapi_schema = schema
        return schema

    fastapi_app.openapi = custom_openapi  # type: ignore[method-assign]

    return fastapi_app


def __getattr__(name: str) -> FastAPI:
    # Lazily build the default ASGI app so test imports do not require env vars at import time.
    if name == "app":
        return create_app()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
