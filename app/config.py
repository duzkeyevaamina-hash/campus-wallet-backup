"""Settings for the API and the worker, read from environment variables.

Every value has a safe default for local development, except the MinIO
credentials: those must come from .env (never from Git).
"""
from __future__ import annotations

import os
import socket
from dataclasses import dataclass


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Environment variable {name} is required (see .env.example)")
    return value


@dataclass(frozen=True)
class Settings:
    minio_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    originals_bucket: str
    backup_bucket: str
    catalogue_path: str
    max_upload_bytes: int
    auto_backup: bool
    worker_id: str
    worker_poll_seconds: float
    job_lease_seconds: int
    max_job_attempts: int
    database_url: str | None   # set -> catalogue + wallet in YugabyteDB; empty -> endterm SQLite mode
    db_pool_max: int
    run_id: str                # my unique run id: in /health, S3 keys, catalogue rows and receipts
    admin_token: str | None    # required in X-Admin-Token on every write endpoint when set


def load_settings() -> Settings:
    return Settings(
        minio_endpoint=_env("MINIO_ENDPOINT", "http://localhost:9000"),
        s3_access_key=_env("S3_ACCESS_KEY"),
        s3_secret_key=_env("S3_SECRET_KEY"),
        s3_region=_env("S3_REGION", "us-east-1"),
        originals_bucket=_env("ORIGINALS_BUCKET", "campus-originals"),
        backup_bucket=_env("BACKUP_BUCKET", "campus-backups"),
        catalogue_path=_env("CATALOGUE_PATH", "./data/catalogue.db"),
        max_upload_bytes=int(_env("MAX_UPLOAD_BYTES", str(10 * 1024 * 1024))),
        auto_backup=_env("AUTO_BACKUP", "true").lower() in ("1", "true", "yes"),
        worker_id=os.getenv("WORKER_ID") or f"worker-{socket.gethostname()}",
        worker_poll_seconds=float(_env("WORKER_POLL_SECONDS", "2")),
        job_lease_seconds=int(_env("JOB_LEASE_SECONDS", "60")),
        max_job_attempts=int(_env("MAX_JOB_ATTEMPTS", "3")),
        database_url=os.getenv("DATABASE_URL") or None,
        db_pool_max=int(_env("DB_POOL_MAX", "20")),
        run_id=_env("RUN_ID", "CWFB-DEFAULT-RUN"),
        admin_token=os.getenv("ADMIN_TOKEN") or None,
    )
