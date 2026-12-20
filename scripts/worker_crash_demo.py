"""B5 - backup-worker lease recovery: kill a worker in the middle of a job.

What happens:
  1. upload a file WITHOUT automatic backup, then request a backup with slow_seconds=25
     (demo flag: on its first attempt the worker sleeps 25 s mid-job)
  2. wait until worker-1 or worker-2 claims the job (status=running, claimed_by=...)
  3. `docker compose kill backup-worker-N`  = a crash: no cleanup, the job stays 'running'
  4. after the lease (JOB_LEASE_SECONDS, default 15 s) the OTHER worker re-claims it
     (attempts=2) and finishes; the backup is verified
  5. start the killed worker again

Run from the repo folder:   python scripts/worker_crash_demo.py
Results: evidence/worker_crash-<time>.json
"""
from __future__ import annotations

import time

from _client import RUN_ID, Api, compose, ensure, now_iso, save_json, service_of_worker, stamp, wait_healthy


def main() -> None:
    api = Api()
    wait_healthy(api, 60)
    t0 = time.time()
    rel = lambda: round(time.time() - t0, 1)  # noqa: E731
    timeline = []

    def log(msg: str) -> None:
        print(f"  t={rel():>6}s  {msg}")
        timeline.append({"t": rel(), "event": msg})

    content = f"lease recovery evidence for {RUN_ID} {stamp()}\n".encode()
    status, up, _ = api.upload("/files?auto_backup=false", "crash-test.txt", content)
    ensure(status == 201, f"upload {status} {up}")
    file_id = up["file"]["id"]
    log(f"uploaded file {file_id} (no automatic backup)")

    status, res, _ = api.post(f"/files/{file_id}/backup?slow_seconds=25")
    ensure(status == 202, f"backup request {status} {res}")
    job_id = res["job"]["id"]
    log(f"backup job {job_id} enqueued with slow_seconds=25")

    victim = None
    while time.time() - t0 < 30:
        _, job, _ = api.get(f"/jobs/{job_id}")
        if job["status"] == "running":
            victim = job["claimed_by"]
            log(f"job claimed by {victim} (attempt {job['attempts']}) - it is now sleeping mid-job")
            break
        time.sleep(0.5)
    ensure(victim in ("worker-1", "worker-2"), f"job was not claimed by a known worker: {victim}")
    time.sleep(2)

    compose("kill", service_of_worker(victim))
    t_kill = rel()
    log(f"docker compose kill {service_of_worker(victim)}  (crash: the job row still says running/{victim})")

    seen_reclaim = None
    final = None
    while time.time() - t0 < 120:
        _, job, _ = api.get(f"/jobs/{job_id}")
        if job["claimed_by"] != victim and seen_reclaim is None and job["status"] == "running":
            seen_reclaim = rel()
            log(f"job RE-CLAIMED by {job['claimed_by']} (attempt {job['attempts']}) "
                f"{seen_reclaim - t_kill:.1f}s after the kill")
        if job["status"] in ("done", "failed"):
            if seen_reclaim is None and job["claimed_by"] != victim:  # re-claimed and finished between two polls
                seen_reclaim = rel()
                log(f"job RE-CLAIMED by {job['claimed_by']} (attempt {job['attempts']}) "
                    f"~{seen_reclaim - t_kill:.1f}s after the kill")
            final = job
            log(f"job {job['status']} by {job['claimed_by']} after {job['attempts']} attempts")
            break
        time.sleep(0.5)
    ensure(final is not None and final["status"] == "done", f"job did not finish: {final}")

    _, verify, _ = api.get(f"/files/{file_id}/verify")
    log(f"verify: original_ok={verify['original_ok']} backup_ok={verify['backup_ok']} sha={verify['backup_sha256']}")
    _, events, _ = api.get(f"/files/{file_id}/events")

    compose("start", service_of_worker(victim))
    log(f"docker compose start {service_of_worker(victim)} (back in the pool)")

    result = {
        "run_at": now_iso(), "run_id": RUN_ID, "file_id": file_id, "job_id": job_id, "killed_worker": victim,
        "lease_seconds_configured": "JOB_LEASE_SECONDS (default 15)",
        "kill_at_s": t_kill, "reclaimed_at_s": seen_reclaim,
        "seconds_from_kill_to_reclaim": round(seen_reclaim - t_kill, 1) if seen_reclaim else None,
        "finished_by": final["claimed_by"], "attempts": final["attempts"],
        "backup_ok": verify["backup_ok"], "timeline": timeline,
        "events": [{"event": e["event"], "detail": e["detail"], "at": e["created_at"]} for e in events["events"]],
    }
    print("\n  audit log:")
    for e in result["events"]:
        print(f"    {e['event']:<28} {e['detail']}")
    path = save_json(f"worker_crash-{stamp()}.json", result)
    print(f"\n  OK - job survived the crash. Saved {path}")


if __name__ == "__main__":
    main()
