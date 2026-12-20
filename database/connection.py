"""PostgreSQL connection pooling and helper utilities powered by psycopg 3."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg_pool import ConnectionPool

from config.settings import DatabaseSettings, get_settings

logger = logging.getLogger(__name__)

_pool: ConnectionPool | None = None


def get_pool(db_settings: DatabaseSettings | None = None) -> ConnectionPool:
    """Return a lazily initialized shared psycopg connection pool."""
    global _pool
    if _pool is not None and not _pool.closed:
        return _pool

    cfg = db_settings or get_settings().database
    dsn = cfg.build_dsn()
    logger.info(
        "Initializing PostgreSQL connection pool",
        extra={
            "dsn": cfg.build_safe_display_dsn(),
            "min_size": cfg.pool_min_size,
            "max_size": cfg.pool_max_size,
        },
    )
    _pool = ConnectionPool(
        conninfo=dsn,
        min_size=cfg.pool_min_size,
        max_size=cfg.pool_max_size,
        timeout=cfg.connect_timeout,
        open=True,
    )
    return _pool


@contextmanager
def get_connection(db_settings: DatabaseSettings | None = None) -> Iterator[psycopg.Connection]:
    """Yield a healthy pooled PostgreSQL connection."""
    pool = get_pool(db_settings)
    with pool.connection() as conn:
        yield conn


def open_single_connection(
    db_settings: DatabaseSettings | None = None,
    db_name_override: str | None = None,
    autocommit: bool = False,
) -> psycopg.Connection:
    """Open a standalone psycopg connection (used by CLI tools and tests)."""
    cfg = db_settings or get_settings().database
    return psycopg.connect(
        conninfo=cfg.build_dsn(db_name_override=db_name_override),
        connect_timeout=cfg.connect_timeout,
        autocommit=autocommit,
    )


def close_pool() -> None:
    """Gracefully close the global connection pool if open."""
    global _pool
    if _pool is not None:
        if not _pool.closed:
            _pool.close()
        _pool = None
        logger.info("PostgreSQL connection pool closed")


def check_database_health(db_settings: DatabaseSettings | None = None) -> tuple[bool, str]:
    """Return (is_healthy, diagnostic_message) for PostgreSQL connectivity."""
    try:
        with open_single_connection(db_settings=db_settings) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database(), version()")
                db_name, version = cur.fetchone()
        return True, f"Connected to {db_name} ({version.split(',')[0]})"
    except Exception as exc:
        return False, str(exc)
