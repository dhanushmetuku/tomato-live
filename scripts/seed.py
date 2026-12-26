"""Idempotently seed admin (if env set) and demo accounts (if SEED_DEMO=true)."""

from __future__ import annotations

import asyncio
import logging

from app.config import load_settings
from app.domain.auth import seed_admin_if_configured, seed_demo_actors
from app.infra.db import create_pool
from app.logging_config import configure_logging

logger = logging.getLogger(__name__)


async def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    pool = await create_pool(settings)
    try:
        admin_created = await seed_admin_if_configured(pool, settings)
        demo_results = await seed_demo_actors(pool, settings)
        logger.info(
            "Seed script complete",
            extra={"admin_created": admin_created, "demo": demo_results},
        )
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
