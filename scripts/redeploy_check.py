"""B8 - redeploy the whole stack and prove the data survives.

1. snapshot: counts + SHA-256 digest of every ledger entry, reconciliation, one receipt
2. docker compose down        (containers and network removed, named volumes KEPT)
3. fresh containers on the same volumes: the 3 yb nodes are started together (cluster_up in _client.py;
   plain `docker compose up -d` would wait for yb1 alone, which cannot get a Raft majority), then the rest
4. wait until the API is healthy, take the snapshot again, verify the receipt, make a new transfer
5. before == after  ->  nothing was lost

Run from the repo folder:    python scripts/redeploy_check.py
(--no-docker: only compare, if you prefer to type down/up yourself between two runs)
Results: evidence/redeploy-<time>.json
"""
from __future__ import annotations

import argparse
import time

from _client import (RUN_ID, Api, cluster_up, compose, ensure, make_funded_accounts, new_key, now_iso, save_json, stamp,
                     wait_healthy, wait_until_quiet)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--no-docker", action="store_true")
    args = p.parse_args()
    api = Api()
    wait_healthy(api, 60)

    # make sure there is at least one transfer with a receipt to check afterwards
    a, b = make_funded_accounts(api, 2, "10000.00", f"redeploy-{stamp()}")
    status, res, _ = api.post("/transfers", {"from_account": a, "to_account": b, "amount": "123.45"}, key=new_key("rd"))
    ensure(status == 201, f"transfer {status} {res}")
    tid = res["transfer"]["id"]

    wait_until_quiet(api)  # every receipt generated and backed up, so the counts are stable
    _, before, _ = api.get("/wallet/snapshot")
    _, rec_before, _ = api.get("/wallet/reconcile")
    print(f"BEFORE: {before}")

    timings = {}
    if not args.no_docker:
        t = time.time()
        print("docker compose down  (volumes are kept) ...")
        compose("down", capture=False)
        timings["down_s"] = round(time.time() - t, 1)
        t = time.time()
        print("starting the stack again (all three yb nodes together, then the rest) ...")
        timings["up_command_s"] = cluster_up()
        timings["until_healthy_s"] = round(wait_healthy(api, 420) + timings["up_command_s"], 1)
        print(f"stack healthy again after {timings['until_healthy_s']} s")
    else:
        input("Now run `docker compose down` and `docker compose up -d`, wait, then press Enter ")
        wait_healthy(api, 420)

    _, after, _ = api.get("/wallet/snapshot")
    _, rec_after, _ = api.get("/wallet/reconcile")
    _, receipt, _ = api.get(f"/transfers/{tid}/receipt/verify")
    status, new_t, _ = api.post("/transfers", {"from_account": b, "to_account": a, "amount": "1.00"}, key=new_key("rd"))
    print(f"AFTER:  {after}")
    compared = ["accounts", "transfers", "ledger_entries", "receipts", "files", "ledger_sha256"]
    same = all(before[k] == after[k] for k in compared)
    # verified_backups may only grow (a worker can finish a job after the restart); it must never shrink
    same = same and after["verified_backups"] >= before["verified_backups"]
    result = {
        "run_at": now_iso(), "run_id": RUN_ID, "timings": timings, "before": before, "after": after, "identical": same,
        "reconcile_before": rec_before.get("ok"), "reconcile_after": rec_after.get("ok"),
        "receipt_checked": tid, "receipt_after": receipt, "new_transfer_after_redeploy_status": status,
    }
    path = save_json(f"redeploy-{stamp()}.json", result)
    print(f"\n  ledger digest before = {before['ledger_sha256']}\n  ledger digest after  = {after['ledger_sha256']}")
    print(f"  identical={same}  reconcile after={rec_after.get('ok')}  receipt deterministic={receipt.get('deterministic')}"
          f"  original_ok={receipt.get('original_ok')}  new transfer -> HTTP {status}")
    print(f"  saved {path}")
    ensure(same and rec_after.get("ok") and status == 201, "data did not survive the redeploy")


if __name__ == "__main__":
    main()
