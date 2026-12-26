"""Run pending SQL migrations once against PostgreSQL."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from app.config import load_settings
from app.infra.db import run_migrations
from app.logging_config import configure_logging

logger = logging.getLogger(__name__)


async def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    applied = await run_migrations(settings.database_url, migrations_dir)
    logger.info("Migrations complete", extra={"applied": applied})


if __name__ == "__main__":
    asyncio.run(main())
