"""Background backup worker.

Loop: (1) turn one PENDING receipt into a JSON file, else (2) claim one backup
job -> run the backup with checksum verification -> mark done/failed -> repeat.
Run it with:  python -m app.worker   (or --once)

Crash safety (lease + fencing)
------------------------------
* Claiming a job writes claimed_by + claimed_at in one atomic UPDATE. The
  claim is a LEASE: if the worker dies (docker kill, power loss) the job stays
  'running', and once claimed_at is older than JOB_LEASE_SECONDS any worker
  may claim it again (attempts + 1).
* The backup itself is idempotent: the backup key is backups/<id>/<sha256>,
  so running the same job twice writes the same bytes to the same key.
* Finishing is FENCED: finish_job(... worker_id, attempt) only updates the row
  if this worker still owns this attempt. A slow worker that was presumed
  dead cannot overwrite the result of the worker that took over.
* A job that keeps losing its worker is failed after MAX_JOB_ATTEMPTS.
"""
from __future__ import annotations

import argparse
import logging
import signal
import time

from .config import load_settings
from .factory import build_services
from .service import AppError, BackupService

log = logging.getLogger("worker")
_running = True


def _stop(*_: object) -> None:
    global _running
    _running = False
    log.info("stop signal received, finishing current job")


def process_one(svc: BackupService, worker_id: str, lease_seconds: int, max_attempts: int) -> bool:
    """Claim and run a single job. Returns False when the queue is empty."""
    cat = svc.catalogue
    job = cat.claim_next_job(worker_id, lease_seconds)
    if job is None:
        return False
    job_id, file_id, attempt = job["id"], job["file_id"], job["attempts"]
    log.info("claimed job=%s file=%s attempt=%s", job_id, file_id, attempt)
    cat.add_event(file_id, "backup_job_claimed", job_id=job_id, worker=worker_id, attempt=attempt)

    if attempt > max_attempts:  # lease expired again and again: give up loudly
        cat.finish_job(job_id, "failed", f"gave up after {attempt - 1} attempts", worker_id, attempt)
        cat.add_event(file_id, "backup_job_gave_up", job_id=job_id, attempts=attempt - 1)
        log.error("job=%s FAILED: too many attempts", job_id)
        return True

    slow = int(job.get("slow_seconds") or 0)
    if slow and attempt == 1:  # demo hook for B5 (first attempt only): time to `docker compose kill` this worker
        log.info("job=%s demo: sleeping %ss mid-job (kill me now to test lease recovery)", job_id, slow)
        time.sleep(slow)

    try:
        result = svc.run_backup(file_id)
    except AppError as exc:  # a clear business error (missing/corrupted original): do not retry
        if cat.finish_job(job_id, "failed", exc.message, worker_id, attempt):
            log.error("job=%s FAILED: %s", job_id, exc.message)
        else:
            log.warning("job=%s lost its lease; result discarded", job_id)
        return True
    except Exception as exc:  # infrastructure error (MinIO or DB down...): retry a few times
        if attempt >= max_attempts:
            cat.finish_job(job_id, "failed", repr(exc), worker_id, attempt)
            log.exception("job=%s FAILED after %s attempts", job_id, attempt)
        else:
            cat.release_job(job_id, repr(exc), worker_id, attempt)
            log.warning("job=%s error, will retry: %r", job_id, exc)
        return True

    if cat.finish_job(job_id, "done", None, worker_id, attempt):
        log.info("job=%s DONE original=%s backup=%s verified=%s key=%s",
                 job_id, result["original_sha256"], result["backup_sha256"], result["verified"], result["key"])
    else:
        # someone else re-claimed the job while we were slow; the backup we wrote is still
        # correct (same key, same bytes), but the job row belongs to the new owner now
        log.warning("job=%s finished but lease was lost (re-claimed by another worker); not overwriting", job_id)
        cat.add_event(file_id, "backup_result_fenced_off", job_id=job_id, worker=worker_id, attempt=attempt)
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Campus Wallet backup worker")
    parser.add_argument("--once", action="store_true", help="process the queue once and exit")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings()
    services = build_services(settings, pool_max=4)
    svc = services.files
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    log.info("worker %s started, polling every %ss, lease %ss",
             settings.worker_id, settings.worker_poll_seconds, settings.job_lease_seconds)

    while _running:
        try:
            worked = False
            if services.receipts is not None:  # outbox first: pending receipts become files
                made = services.receipts.generate_next()
                if made:
                    log.info("receipt generated transfer=%s file=%s sha256=%s",
                             made["transfer_id"], made["file_id"], made["sha256"])
                    worked = True
            if not worked:
                worked = process_one(svc, settings.worker_id, settings.job_lease_seconds, settings.max_job_attempts)
        except Exception as exc:  # e.g. database briefly unreachable during a node failure
            log.warning("worker loop error (will retry): %r", exc)
            worked = False
        if args.once and not worked:
            break
        if not worked:
            time.sleep(settings.worker_poll_seconds)


if __name__ == "__main__":
    main()
