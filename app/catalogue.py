"""File catalogue: metadata, backups, backup jobs and an audit log, in SQLite.

Why SQLite? The endterm system is single-node: one API and one worker on
one machine. SQLite in WAL mode lets both containers share one database
file on a Docker volume, with no extra database server to run.

Tables
------
files        one row per uploaded file (name, size, SHA-256, S3 key, status)
backups      one row per backup copy (bucket, key, SHA-256, verified flag)
backup_jobs  the queue the worker reads (pending -> running -> done/failed)
events       audit log: every upload / backup / delete / restore step
"""
from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    id              TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL DEFAULT 'local',
    original_name   TEXT NOT NULL,
    content_type    TEXT NOT NULL,
    size_bytes      INTEGER NOT NULL CHECK (size_bytes > 0),
    sha256          TEXT NOT NULL CHECK (length(sha256) = 64),
    original_bucket TEXT NOT NULL,
    original_key    TEXT NOT NULL,
    status          TEXT NOT NULL,   -- uploaded | backed_up | original_lost | restored
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backups (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id     TEXT NOT NULL REFERENCES files(id),
    bucket      TEXT NOT NULL,
    object_key  TEXT NOT NULL,
    sha256      TEXT NOT NULL,
    size_bytes  INTEGER NOT NULL,
    verified    INTEGER NOT NULL DEFAULT 0,
    verified_at TEXT,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backup_jobs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id     TEXT NOT NULL REFERENCES files(id),
    status      TEXT NOT NULL,       -- pending | running | done | failed
    attempts    INTEGER NOT NULL DEFAULT 0,
    claimed_by  TEXT,
    claimed_at  TEXT,
    finished_at TEXT,
    error       TEXT,
    slow_seconds INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id    TEXT,
    event      TEXT NOT NULL,
    detail     TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON backup_jobs(status, id);
CREATE INDEX IF NOT EXISTS idx_backups_file ON backups(file_id);
CREATE INDEX IF NOT EXISTS idx_events_file ON events(file_id);
"""

TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"  # fixed-width UTC, so string comparison == time comparison


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime(TIME_FORMAT)


def _row(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


class Catalogue:
    def __init__(self, path: str):
        self.path = path
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        # isolation_level=None -> autocommit; we open transactions explicitly when needed.
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 10000")
        try:
            yield conn
        finally:
            conn.close()

    def init_schema(self) -> None:
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode = WAL")  # API and worker can read/write concurrently
            conn.executescript(SCHEMA)
            for alter in ("ALTER TABLE backup_jobs ADD COLUMN slow_seconds INTEGER NOT NULL DEFAULT 0",
                          "ALTER TABLE files ADD COLUMN run_id TEXT NOT NULL DEFAULT 'local'"):
                try:  # catalogue files created by the endterm version lack these columns
                    conn.execute(alter)
                except sqlite3.OperationalError:
                    pass  # column already exists

    # ---------- files ----------
    def insert_file(self, record: dict[str, Any]) -> None:
        record = {"run_id": "local", **record}
        now = utc_now()
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO files (id, run_id, original_name, content_type, size_bytes, sha256,
                                      original_bucket, original_key, status, created_at, updated_at)
                   VALUES (:id, :run_id, :original_name, :content_type, :size_bytes, :sha256,
                           :original_bucket, :original_key, :status, :now, :now)""",
                {**record, "now": now},
            )

    def insert_file_if_absent(self, record: dict[str, Any]) -> bool:
        record = {"run_id": "local", **record}
        now = utc_now()
        with self.connect() as conn:
            cur = conn.execute(
                """INSERT OR IGNORE INTO files (id, run_id, original_name, content_type, size_bytes, sha256,
                                      original_bucket, original_key, status, created_at, updated_at)
                   VALUES (:id, :run_id, :original_name, :content_type, :size_bytes, :sha256,
                           :original_bucket, :original_key, :status, :now, :now)""",
                {**record, "now": now},
            )
            return cur.rowcount == 1

    def get_file(self, file_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            return _row(conn.execute("SELECT * FROM files WHERE id = ?", (file_id,)).fetchone())

    def list_files(self, limit: int = 100) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM files ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
            return [dict(r) for r in rows]

    def set_file_status(self, file_id: str, status: str) -> None:
        with self.connect() as conn:
            conn.execute("UPDATE files SET status = ?, updated_at = ? WHERE id = ?", (status, utc_now(), file_id))

    # ---------- backups ----------
    def insert_backup(self, file_id: str, bucket: str, key: str, sha256: str, size: int, verified: bool) -> int:
        now = utc_now()
        with self.connect() as conn:
            cur = conn.execute(
                """INSERT INTO backups (file_id, bucket, object_key, sha256, size_bytes, verified, verified_at, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (file_id, bucket, key, sha256, size, int(verified), now if verified else None, now),
            )
            return int(cur.lastrowid)

    def list_backups(self, file_id: str) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM backups WHERE file_id = ? ORDER BY id DESC", (file_id,)).fetchall()
            return [dict(r) for r in rows]

    def latest_verified_backup(self, file_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            return _row(conn.execute(
                "SELECT * FROM backups WHERE file_id = ? AND verified = 1 ORDER BY id DESC LIMIT 1", (file_id,)
            ).fetchone())

    # ---------- jobs ----------
    def enqueue_job(self, file_id: str, slow_seconds: int = 0) -> tuple[dict[str, Any], bool]:
        """Create a pending backup job unless one is already pending/running.

        Returns (job, created).
        """
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")  # take the write lock: no duplicate jobs
            try:
                existing = conn.execute(
                    "SELECT * FROM backup_jobs WHERE file_id = ? AND status IN ('pending','running') ORDER BY id LIMIT 1",
                    (file_id,),
                ).fetchone()
                if existing is not None:
                    conn.execute("COMMIT")
                    return dict(existing), False
                cur = conn.execute(
                    "INSERT INTO backup_jobs (file_id, status, slow_seconds, created_at) VALUES (?, 'pending', ?, ?)",
                    (file_id, slow_seconds, utc_now()),
                )
                job = conn.execute("SELECT * FROM backup_jobs WHERE id = ?", (cur.lastrowid,)).fetchone()
                conn.execute("COMMIT")
                return dict(job), True
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def claim_next_job(self, worker_id: str, lease_seconds: int) -> dict[str, Any] | None:
        """Atomically claim the oldest pending job (or a 'running' job whose lease expired,
        e.g. because a worker crashed). One UPDATE ... RETURNING statement = one atomic step,
        so two workers can never claim the same job."""
        now = datetime.now(timezone.utc)
        stale_before = (now - timedelta(seconds=lease_seconds)).strftime(TIME_FORMAT)
        with self.connect() as conn:
            row = conn.execute(
                """UPDATE backup_jobs
                      SET status = 'running', claimed_by = ?, claimed_at = ?, attempts = attempts + 1
                    WHERE id = (SELECT id FROM backup_jobs
                                 WHERE status = 'pending'
                                    OR (status = 'running' AND claimed_at < ?)
                                 ORDER BY id LIMIT 1)
                RETURNING *""",
                (worker_id, now.strftime(TIME_FORMAT), stale_before),
            ).fetchone()
            return _row(row)

    def finish_job(self, job_id: int, status: str, error: str | None = None,
                   worker_id: str | None = None, attempt: int | None = None) -> bool:
        """Mark a job done/failed. With worker_id + attempt the update is fenced: it only
        succeeds if this worker still owns this attempt (see PgCatalogue.finish_job)."""
        sql = "UPDATE backup_jobs SET status = ?, error = ?, finished_at = ? WHERE id = ?"
        params: list[Any] = [status, error, utc_now(), job_id]
        if worker_id is not None:
            sql += " AND claimed_by = ? AND attempts = ? AND status = 'running'"
            params += [worker_id, attempt]
        with self.connect() as conn:
            return conn.execute(sql, params).rowcount == 1

    def release_job(self, job_id: int, error: str, worker_id: str | None = None, attempt: int | None = None) -> bool:
        """Put a job back to 'pending' so it is retried."""
        sql = "UPDATE backup_jobs SET status = 'pending', error = ?, claimed_by = NULL, claimed_at = NULL WHERE id = ?"
        params: list[Any] = [error, job_id]
        if worker_id is not None:
            sql += " AND claimed_by = ? AND attempts = ? AND status = 'running'"
            params += [worker_id, attempt]
        with self.connect() as conn:
            return conn.execute(sql, params).rowcount == 1

    def job_counts(self) -> dict[str, int]:
        with self.connect() as conn:
            rows = conn.execute("SELECT status, COUNT(*) AS n FROM backup_jobs GROUP BY status").fetchall()
            return {r["status"]: int(r["n"]) for r in rows}

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            return _row(conn.execute("SELECT * FROM backup_jobs WHERE id = ?", (job_id,)).fetchone())

    def list_jobs(self, file_id: str) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM backup_jobs WHERE file_id = ? ORDER BY id DESC", (file_id,)).fetchall()
            return [dict(r) for r in rows]

    # ---------- events ----------
    def add_event(self, file_id: str | None, event: str, /, **detail: Any) -> None:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO events (file_id, event, detail, created_at) VALUES (?, ?, ?, ?)",
                (file_id, event, json.dumps(detail, sort_keys=True), utc_now()),
            )

    def list_events(self, file_id: str) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM events WHERE file_id = ? ORDER BY id", (file_id,)).fetchall()
            out = []
            for r in rows:
                item = dict(r)
                item["detail"] = json.loads(item["detail"]) if item["detail"] else {}
                out.append(item)
            return out
