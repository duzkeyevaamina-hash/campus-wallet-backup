"""Write evidence/run_manifest.txt (lab Part D1) from the real final run.

Fills in what it can find by itself: RUN_ID, Git remote/commit/tags, host, Docker
versions, buckets, and a summary of the newest result file of every experiment in
evidence/. With --run-tests it also runs the full pytest suite in the api container and
saves the raw output to evidence/pytest-<time>.txt.

Run it LAST, after all experiments and after the final commit:
    python scripts/make_manifest.py --name "Duzkeyeva Amina" --student-id 12345 --run-tests
Lines marked FILL IN are for you to complete by hand.
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import platform
import subprocess

from _client import RESULTS_DIR, REPO_ROOT, RUN_ID, _dotenv, compose, now_iso, save_text, stamp


def sh(*cmd: str) -> str:
    try:
        out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=60)
        return out.stdout.strip() if out.returncode == 0 else ""
    except Exception as exc:  # tool missing
        return f"(not available: {exc.__class__.__name__})"


def ram_gb() -> str:
    try:
        if os.name == "nt":
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                            ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                            ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                            ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                            ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat))
            return f"{stat.ullTotalPhys / 2**30:.1f} GB"
        return f"{os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES') / 2**30:.1f} GB"
    except Exception:
        return "FILL IN"


def newest(prefix: str) -> dict | None:
    files = sorted(RESULTS_DIR.glob(f"{prefix}*.json"))
    if not files:
        return None
    data = json.loads(files[-1].read_text(encoding="utf-8"))
    data["_file"] = files[-1].name
    return data


def mask(bucket: str | None) -> str:
    if not bucket:
        return "FILL IN"
    return bucket if len(bucket) <= 6 else bucket[:3] + "*" * (len(bucket) - 6) + bucket[-3:]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--name", default="FILL IN")
    p.add_argument("--student-id", default="FILL IN")
    p.add_argument("--run-tests", action="store_true", help="run pytest in the api container and save the output")
    args = p.parse_args()

    test_line = "FILL IN (paste the last line of: docker compose exec api pytest -v)"
    if args.run_tests:
        proc = compose("exec", "-T", "api", "pytest", "-v", check=False, timeout=900)
        raw = (proc.stdout or "") + (proc.stderr or "")
        name = f"pytest-{stamp()}.txt"
        save_text(name, raw)
        last = [ln for ln in raw.splitlines() if " passed" in ln or " failed" in ln or " error" in ln]
        test_line = f"{last[-1].strip('= ') if last else 'see file'} (raw output: evidence/{name})"

    demo, crash = newest("final_demo"), newest("worker_crash")
    raft1, raft2 = newest("raft-one-node"), newest("raft-two-nodes")
    load, redeploy = newest("loadtest"), newest("redeploy")

    def raft_line(r):
        if not r:
            return "not run yet"
        c = r["correctness"]
        return (f"killed {r['killed']}; longest gap without success {r['longest_gap_without_success_s']} s; "
                f"acked transfers lost {c['acknowledged_but_missing']}; reconcile ok={c['reconcile_ok_after']} "
                f"({r.get('_file')})")

    lines = [
        "Campus Wallet - run manifest",
        f"Generated: {now_iso()}",
        "",
        f"Student name / student ID: {args.name} / {args.student_id}",
        f"RUN_ID: {RUN_ID or 'FILL IN (set RUN_ID in .env)'}",
        f"Git repository: {sh('git', 'config', '--get', 'remote.origin.url') or 'FILL IN'}",
        f"Final commit hash: {sh('git', 'rev-parse', 'HEAD') or 'FILL IN'}",
        f"Endterm tag: {sh('git', 'describe', '--tags', '--abbrev=0', '--match', 'endterm*') or 'FILL IN'}",
        f"Host machine (OS, CPU, RAM): {platform.platform()}, {platform.processor() or platform.machine()}, {ram_gb()}",
        f"Docker / Docker Compose version: {sh('docker', '--version')} / {sh('docker', 'compose', 'version')}",
        "MinIO endpoint (local run): http://localhost:9000",
        f"S3 bucket names: {mask(_dotenv('ORIGINALS_BUCKET') or 'campus-originals')}, "
        f"{mask(_dotenv('BACKUP_BUCKET') or 'campus-backups')}",
        f"Test start/end time with timezone: {demo.get('started') if demo else 'FILL IN'} .. {now_iso()}",
        f"Integration test result: {test_line}",
        "Worker-recovery test result: " + (
            f"killed {crash['killed_worker']}; job re-claimed {crash['seconds_from_kill_to_reclaim']} s after the "
            f"kill, finished by {crash['finished_by']} on attempt {crash['attempts']}; backup_ok={crash['backup_ok']} "
            f"({crash['_file']})" if crash else "not run yet"),
        f"DB-node failure test result (one node): {raft_line(raft1)}",
        f"DB-node failure test result (two nodes): {raft_line(raft2)}",
        "Load-test result summary: " + ("; ".join(
            f"{lv['clients']} clients: {lv['throughput_ok_per_s']} ok/s, p95 {lv['p95_ms']} ms, {lv['errors']} errors"
            for lv in load["levels"]) + f"; reconcile ok={load['reconcile_ok_after']} ({load['_file']})"
            if load else "not run yet"),
        "Known limitations: all 3 DB nodes, MinIO and the app share one host and one disk (host-level single "
        "point of failure); MinIO is outside the DB transaction (receipt files are written after the commit "
        "from the outbox row); no lease heartbeat; RF3 tolerates one node failure, not two.",
        "",
        "Local deployment record (B8):",
        "Docker Compose project name: campus-wallet",
        "Deployment smoke-test results (health, transfer, restore): " + (
            f"health ok, transfer 201, receipt restore byte_identical={demo['restore'].get('original_ok')} "
            f"({demo['_file']})" if demo else "FILL IN"),
        "Redeploy result (data survived the restart): " + (
            f"identical={redeploy['identical']}, ledger sha256 {redeploy['after']['ledger_sha256'][:16]}..., "
            f"reconcile ok={redeploy['reconcile_after']} ({redeploy['_file']})" if redeploy else "not run yet"),
    ]
    path = save_text("run_manifest.txt", "\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nsaved {path}  - complete every FILL IN line, then commit it")


if __name__ == "__main__":
    main()
