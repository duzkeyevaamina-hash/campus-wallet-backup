"""One-shot database setup, run by the `db-init` container:  python -m app.init_db

1. wait until the YugabyteDB cluster accepts YSQL connections
2. create the tables (idempotent: CREATE ... IF NOT EXISTS)
3. create the separate test database used by `pytest` (so tests never touch real data)
"""
from __future__ import annotations

import logging
import os
import sys
import time

import psycopg

from .schema import apply_schema

log = logging.getLogger("init_db")


def connect_with_retry(url: str, timeout_s: float = 240) -> psycopg.Connection:
    deadline = time.time() + timeout_s
    last: Exception | None = None
    while time.time() < deadline:
        try:
            conn = psycopg.connect(url, autocommit=True, connect_timeout=5)
            conn.execute("SELECT 1")
            return conn
        except Exception as exc:  # cluster still starting
            last = exc
            log.info("database not ready yet: %s", str(exc).splitlines()[0][:150] if str(exc) else exc)
            time.sleep(3)
    raise RuntimeError(f"database not reachable after {timeout_s}s: {last}")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    url = os.environ["DATABASE_URL"]
    test_db = os.getenv("TEST_DATABASE_NAME", "campus_test")

    conn = connect_with_retry(url)
    for attempt in range(1, 6):  # DDL can hit a transient error while tablets are being created
        try:
            apply_schema(conn)
            break
        except psycopg.Error as exc:
            log.warning("schema attempt %s failed: %s", attempt, exc)
            if attempt == 5:
                raise
            time.sleep(5)
            conn = connect_with_retry(url)
    log.info("schema ready")

    try:
        rows = conn.execute("SELECT version()").fetchone()
        log.info("server: %s", rows[0][:120])
        servers = conn.execute("SELECT host, port FROM yb_servers() ORDER BY host").fetchall()
        log.info("YugabyteDB nodes: %s", ", ".join(f"{h}:{p}" for h, p in servers))
    except psycopg.Error:
        log.info("not YugabyteDB (yb_servers() missing) - fine for local PostgreSQL")

    if test_db:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (test_db,)).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{test_db}"')
            log.info("created test database %s", test_db)
    conn.close()
    log.info("db-init finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
