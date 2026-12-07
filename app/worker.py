"""Background backup worker.

Loop: claim one job -> run the backup with checksum verification -> mark
done/failed -> repeat. Run it with:  python -m app.worker   (or --once)
"""
from __future__ import annotations

import argparse
import logging
import signal
import time

from .catalogue import Catalogue
from .config import Settings, load_settings
from .service import AppError, BackupService
from .storage import S3Storage

log = logging.getLogger("worker")
_running = True


def _stop(*_: object) -> None:
    global _running
    _running = False
    log.info("stop signal received, finishing current job")


def build_service(s: Settings) -> BackupService:
    catalogue = Catalogue(s.catalogue_path)
    catalogue.init_schema()
    storage = S3Storage(s.minio_endpoint, s.s3_access_key, s.s3_secret_key, s.s3_region)
    return BackupService(storage, catalogue, s.originals_bucket, s.backup_bucket, s.max_upload_bytes, s.auto_backup)


def process_one(svc: BackupService, worker_id: str, lease_seconds: int, max_attempts: int) -> bool:
    """Claim and run a single job. Returns False when the queue is empty."""
    job = svc.catalogue.claim_next_job(worker_id, lease_seconds)
    if job is None:
        return False
    job_id, file_id = job["id"], job["file_id"]
    log.info("claimed job=%s file=%s attempt=%s", job_id, file_id, job["attempts"])
    svc.catalogue.add_event(file_id, "backup_job_claimed", job_id=job_id, worker=worker_id, attempt=job["attempts"])
    try:
        result = svc.run_backup(file_id)
    except AppError as exc:  # a clear business error (missing/corrupted original): do not retry
        svc.catalogue.finish_job(job_id, "failed", exc.message)
        log.error("job=%s FAILED: %s", job_id, exc.message)
        return True
    except Exception as exc:  # infrastructure error (MinIO down...): retry a few times
        if job["attempts"] >= max_attempts:
            svc.catalogue.finish_job(job_id, "failed", repr(exc))
            log.exception("job=%s FAILED after %s attempts", job_id, job["attempts"])
        else:
            svc.catalogue.release_job(job_id, repr(exc))
            log.warning("job=%s error, will retry: %r", job_id, exc)
        return True
    svc.catalogue.finish_job(job_id, "done")
    log.info("job=%s DONE original=%s backup=%s verified=%s key=%s",
             job_id, result["original_sha256"], result["backup_sha256"], result["verified"], result["key"])
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Campus Wallet backup worker")
    parser.add_argument("--once", action="store_true", help="process the queue once and exit")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings()
    svc = build_service(settings)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    log.info("worker %s started, polling every %ss", settings.worker_id, settings.worker_poll_seconds)

    while _running:
        worked = process_one(svc, settings.worker_id, settings.job_lease_seconds, settings.max_job_attempts)
        if args.once and not worked:
            break
        if not worked:
            time.sleep(settings.worker_poll_seconds)


if __name__ == "__main__":
    main()
