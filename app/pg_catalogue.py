"""File catalogue stored in the distributed database (YugabyteDB / PostgreSQL).

Same methods as the SQLite `Catalogue` from the endterm, so `BackupService`
and the worker work with either one. In the integrated system the catalogue
lives next to the wallet tables, so it is replicated by Raft like the money
data, and several workers can share the job queue safely.
"""
from __future__ import annotations

from typing import Any

from psycopg.types.json import Jsonb

from .db import Database


# Note on ordering: in YugabyteDB every connection caches a block of sequence values, so BIGSERIAL
# ids are unique but NOT in time order across connections. Lists are ordered by created_at first.


class PgCatalogue:
    def __init__(self, db: Database):
        self.db = db

    def init_schema(self) -> None:
        """Schema is created by `python -m app.init_db` (one-shot container), not here."""

    # ---------- files ----------
    def insert_file(self, record: dict[str, Any]) -> None:
        if not self.insert_file_if_absent(record):
            raise ValueError(f"file {record['id']} already exists")

    def insert_file_if_absent(self, record: dict[str, Any]) -> bool:
        """Insert the row unless a file with this id exists. Returns True if inserted."""
        record = {"run_id": "local", **record}
        row = self.db.transaction(lambda c: c.execute(
            """INSERT INTO files (id, run_id, original_name, content_type, size_bytes, sha256,
                                  original_bucket, original_key, status)
               VALUES (%(id)s, %(run_id)s, %(original_name)s, %(content_type)s, %(size_bytes)s, %(sha256)s,
                       %(original_bucket)s, %(original_key)s, %(status)s)
               ON CONFLICT (id) DO NOTHING
               RETURNING id""", record).fetchone())
        return row is not None

    def get_file(self, file_id: str) -> dict[str, Any] | None:
        return self.db.transaction(lambda c: c.execute("SELECT * FROM files WHERE id = %s", (file_id,)).fetchone())

    def list_files(self, limit: int = 100) -> list[dict[str, Any]]:
        return self.db.query("SELECT * FROM files ORDER BY created_at DESC LIMIT %s", (limit,))

    def set_file_status(self, file_id: str, status: str) -> None:
        self.db.transaction(lambda c: c.execute(
            "UPDATE files SET status = %s, updated_at = now() WHERE id = %s", (status, file_id)))

    # ---------- backups ----------
    def insert_backup(self, file_id: str, bucket: str, key: str, sha256: str, size: int, verified: bool) -> int:
        row = self.db.transaction(lambda c: c.execute(
            """INSERT INTO backups (file_id, bucket, object_key, sha256, size_bytes, verified, verified_at)
               VALUES (%s, %s, %s, %s, %s, %s, CASE WHEN %s THEN now() END) RETURNING id""",
            (file_id, bucket, key, sha256, size, verified, verified)).fetchone())
        return int(row["id"])

    def list_backups(self, file_id: str) -> list[dict[str, Any]]:
        return self.db.query("SELECT * FROM backups WHERE file_id = %s ORDER BY created_at DESC, id DESC", (file_id,))

    def latest_verified_backup(self, file_id: str) -> dict[str, Any] | None:
        rows = self.db.query(
            "SELECT * FROM backups WHERE file_id = %s AND verified ORDER BY created_at DESC, id DESC LIMIT 1", (file_id,))
        return rows[0] if rows else None

    # ---------- jobs ----------
    def enqueue_job(self, file_id: str, slow_seconds: int = 0) -> tuple[dict[str, Any], bool]:
        """Create a pending job unless the file already has an active one.
        The partial unique index uq_active_job_per_file makes this safe under concurrency."""
        def tx(c):
            created = c.execute(
                """INSERT INTO backup_jobs (file_id, status, slow_seconds) VALUES (%s, 'pending', %s)
                   ON CONFLICT (file_id) WHERE status IN ('pending', 'running') DO NOTHING
                   RETURNING *""", (file_id, slow_seconds)).fetchone()
            if created is not None:
                return created, True
            existing = c.execute(
                """SELECT * FROM backup_jobs WHERE file_id = %s AND status IN ('pending', 'running')
                   ORDER BY id LIMIT 1""", (file_id,)).fetchone()
            return existing, False
        return self.db.transaction(tx)

    def claim_next_job(self, worker_id: str, lease_seconds: int) -> dict[str, Any] | None:
        """Atomically claim the oldest pending job, or a 'running' job whose lease expired
        (its worker crashed). The condition is repeated in the outer WHERE, so if two workers
        pick the same id, the second one's UPDATE matches 0 rows instead of stealing the job."""
        sql = """
            UPDATE backup_jobs
               SET status = 'running', claimed_by = %(w)s, claimed_at = now(), attempts = attempts + 1
             WHERE id = (SELECT id FROM backup_jobs
                          WHERE status = 'pending'
                             OR (status = 'running' AND claimed_at < now() - make_interval(secs => %(lease)s))
                          ORDER BY created_at, id LIMIT 1)
               AND (status = 'pending'
                    OR (status = 'running' AND claimed_at < now() - make_interval(secs => %(lease)s)))
            RETURNING *"""
        return self.db.transaction(lambda c: c.execute(sql, {"w": worker_id, "lease": float(lease_seconds)}).fetchone())

    def finish_job(self, job_id: int, status: str, error: str | None = None,
                   worker_id: str | None = None, attempt: int | None = None) -> bool:
        """Mark a job done/failed. With worker_id + attempt this is FENCED: it only succeeds if
        this worker still owns this attempt. A worker that was presumed dead (lease expired,
        job re-claimed by someone else) cannot overwrite the new owner's result."""
        sql = "UPDATE backup_jobs SET status = %s, error = %s, finished_at = now() WHERE id = %s"
        params: list[Any] = [status, error, job_id]
        if worker_id is not None:
            sql += " AND claimed_by = %s AND attempts = %s AND status = 'running'"
            params += [worker_id, attempt]
        return self.db.transaction(lambda c: c.execute(sql + " RETURNING id", params).fetchone()) is not None

    def release_job(self, job_id: int, error: str, worker_id: str | None = None, attempt: int | None = None) -> bool:
        """Put a job back to 'pending' so it is retried (fenced like finish_job)."""
        sql = "UPDATE backup_jobs SET status = 'pending', error = %s, claimed_by = NULL, claimed_at = NULL WHERE id = %s"
        params: list[Any] = [error, job_id]
        if worker_id is not None:
            sql += " AND claimed_by = %s AND attempts = %s AND status = 'running'"
            params += [worker_id, attempt]
        return self.db.transaction(lambda c: c.execute(sql + " RETURNING id", params).fetchone()) is not None

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        return self.db.transaction(lambda c: c.execute("SELECT * FROM backup_jobs WHERE id = %s", (job_id,)).fetchone())

    def list_jobs(self, file_id: str) -> list[dict[str, Any]]:
        return self.db.query("SELECT * FROM backup_jobs WHERE file_id = %s ORDER BY created_at DESC, id DESC", (file_id,))

    def job_counts(self) -> dict[str, int]:
        rows = self.db.query("SELECT status, COUNT(*) AS n FROM backup_jobs GROUP BY status")
        return {r["status"]: int(r["n"]) for r in rows}

    # ---------- events ----------
    def add_event(self, file_id: str | None, event: str, /, **detail: Any) -> None:
        self.db.transaction(lambda c: c.execute(
            "INSERT INTO events (file_id, event, detail) VALUES (%s, %s, %s)",
            (file_id, event, Jsonb(detail))))

    def list_events(self, file_id: str) -> list[dict[str, Any]]:
        return self.db.query("SELECT * FROM events WHERE file_id = %s ORDER BY created_at, id", (file_id,))
