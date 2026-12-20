"""Connection pool + "run this in a transaction, retry if it is safe" helper.

YugabyteDB speaks the PostgreSQL protocol (YSQL, port 5433), so the same
code runs against the YugabyteDB cluster in Docker and against a plain
PostgreSQL in unit tests.

DATABASE_URL lists all three nodes, e.g.
    postgresql://yugabyte:yugabyte@yb-1:5433,yb-2:5433,yb-3:5433/yugabyte?load_balance_hosts=random
libpq tries the hosts (in random order) until one answers, so when one node
is down a new connection simply goes to another node.

Why retries are needed
----------------------
* 40001 serialization failure / 40P01 deadlock: two transactions touched the
  same rows; the database aborted one of them, nothing was written, so it is
  safe to run it again.
* Lost connection / Raft leader change while a node is failing: the statement
  fails with a connection or timeout error. Every write in this project gives
  the same result when it runs twice (idempotency key, ids chosen before the
  first try, ON CONFLICT DO NOTHING), so a retry can never create a second
  transfer - even if the first COMMIT actually succeeded.
"""
from __future__ import annotations

import logging
import random
import time
from typing import Any, Callable, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

log = logging.getLogger("db")
T = TypeVar("T")

# SQLSTATE codes that mean "nothing was done, try again"
RETRYABLE_SQLSTATES = {
    "40001",  # serialization_failure (also YugabyteDB "restart read required")
    "40P01",  # deadlock_detected
    "57P01",  # admin_shutdown (node is stopping)
    "57P02",  # crash_shutdown
    "57P03",  # cannot_connect_now (node is starting)
}
# YugabyteDB reports some Raft/RPC problems as XX000 containing these words
RETRYABLE_WORDS = ("timed out", "leader", "network error", "connection", "try again", "aborted")


def is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, PoolTimeout):
        return True  # could not get a working connection in time
    state = getattr(exc, "sqlstate", None)
    if isinstance(exc, psycopg.OperationalError) and state is None:
        return True  # connection refused / closed / lost
    if state is None:
        return False
    if state in RETRYABLE_SQLSTATES or state.startswith("08"):  # 08xxx = connection exception
        return True
    if state == "XX000":
        text = str(exc).lower()
        return any(word in text for word in RETRYABLE_WORDS)
    return False


class Database:
    def __init__(self, url: str, min_size: int = 1, max_size: int = 10, timeout: float = 5.0):
        self.url = url
        self.pool = ConnectionPool(
            url,
            min_size=min_size,
            max_size=max_size,
            timeout=timeout,
            kwargs={"autocommit": True, "row_factory": dict_row},
            check=ConnectionPool.check_connection,  # test a connection before handing it out
            open=False,
        )
        self.pool.open(wait=False)

    def close(self) -> None:
        self.pool.close()

    def transaction(self, fn: Callable[[psycopg.Connection], T], *, retries: int = 10,
                    retry_unique: bool = False, isolation: str | None = None) -> T:
        """Run fn(conn) inside ONE transaction: all its statements commit together or not at all.

        On a retryable error the whole function runs again on a fresh connection.
        retry_unique=True also retries a unique-key violation once: two requests with the
        same idempotency key raced, and the retry reads the winner's row.
        """
        delay = 0.02
        for attempt in range(1, retries + 1):
            try:
                with self.pool.connection() as conn:
                    with conn.transaction():
                        if isolation:
                            conn.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
                        return fn(conn)
            except psycopg.errors.UniqueViolation:
                if not retry_unique or attempt == retries:
                    raise
                retry_unique = False
                log.info("unique violation, retrying once to read the winner")
            except (psycopg.Error, PoolTimeout) as exc:
                if attempt == retries or not is_retryable(exc):
                    raise
                log.warning("retryable DB error (attempt %s/%s): %s",
                            attempt, retries, str(exc).splitlines()[0][:200] if str(exc) else type(exc).__name__)
            time.sleep(delay * random.uniform(0.5, 1.5))  # back off with jitter
            delay = min(delay * 2, 1.0)
        raise RuntimeError("unreachable")

    def query(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        """Read helper with the same retry rules."""
        return self.transaction(lambda c: c.execute(sql, params).fetchall())

    def ping(self) -> bool:
        try:
            self.transaction(lambda c: c.execute("SELECT 1").fetchone(), retries=2)
            return True
        except Exception:
            return False
