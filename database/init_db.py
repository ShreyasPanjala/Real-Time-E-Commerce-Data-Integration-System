"""Idempotent PostgreSQL schema initializer CLI.

Usage:
    python -m database.init_db
    python -m database.init_db --create-database
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from psycopg import sql

from config.logging_config import configure_logging
from config.settings import DatabaseSettings, get_settings
from database.connection import open_single_connection

logger = logging.getLogger(__name__)
SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def ensure_database_exists(db_settings: DatabaseSettings, target_db: str) -> None:
    """Create the target PostgreSQL database if it does not already exist."""
    with open_single_connection(
        db_settings=db_settings, db_name_override="postgres", autocommit=True
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
            if cur.fetchone() is None:
                logger.info("Creating database", extra={"database": target_db})
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(target_db)))
            else:
                logger.info("Database already exists", extra={"database": target_db})


def apply_schema(
    db_settings: DatabaseSettings | None = None,
    db_name_override: str | None = None,
    schema_path: Path = SCHEMA_PATH,
) -> None:
    """Execute idempotent schema DDL against the target PostgreSQL database."""
    cfg = db_settings or get_settings().database
    ddl = schema_path.read_text(encoding="utf-8")
    with open_single_connection(db_settings=cfg, db_name_override=db_name_override) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(ddl)
    logger.info(
        "Database schema applied successfully",
        extra={"dsn": cfg.build_safe_display_dsn(db_name_override)},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize PostgreSQL tables and indexes.")
    parser.add_argument(
        "--create-database",
        action="store_true",
        help="Create the target database if it does not exist yet.",
    )
    parser.add_argument(
        "--db-name",
        default=None,
        help="Optional database name override (defaults to DB_NAME from environment).",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    target_db = args.db_name or settings.database.name
    if args.create_database:
        ensure_database_exists(settings.database, target_db)
    apply_schema(settings.database, db_name_override=args.db_name)


if __name__ == "__main__":
    main()
