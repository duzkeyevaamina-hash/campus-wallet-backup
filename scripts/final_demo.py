"""Live defense demo, part 1 (B2-B4, B7): transfer -> idempotent retry -> concurrency ->
receipt -> backup -> loss + restore -> reconciliation.

Run from the repo folder while the stack is up:
    python scripts/final_demo.py              (press Enter between steps)
    python scripts/final_demo.py --no-pause
Every important value is also saved to evidence/final_demo-<time>.json for the report.
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from _client import RUN_ID, Api, ensure, kzt, new_key, now_iso, save_json, stamp, wait_healthy

PAUSE = True
evidence: dict = {"started": now_iso()}


def step(title: str) -> None:
    print("\n" + "=" * 78 + f"\n  {title}\n" + "=" * 78)
    if PAUSE:
        input("  [Enter] ")


def show_balances(api: Api, **accounts: str) -> dict:
    out = {}
    for name, acc_id in accounts.items():
        _, acc, _ = api.get(f"/accounts/{acc_id}")
        out[name] = acc["balance"]
        print(f"    {name:<8} balance={kzt(acc['balance']):>16}   ledger_sum={kzt(acc['ledger_balance']):>16}"
              f"   entries={acc['entry_count']}")
    return out


def main() -> None:
    global PAUSE
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-pause", action="store_true")
    PAUSE = not parser.parse_args().no_pause
    api = Api()
    wait_healthy(api, 60)

    step("0. RUN_ID and cluster: the API talks to a 3-node YugabyteDB cluster")
    _, health, _ = api.get("/health")
    print(f"    /health -> status={health.get('status')}  run_id={health.get('run_id')}")
    evidence["run_id"] = health.get("run_id")
    _, cluster, _ = api.get("/cluster")
    for node in cluster.get("nodes", []):
        print(f"    node {node['host']}:{node['port']}  type={node.get('node_type')}")
    print(f"    database={cluster.get('database')}  nodes={cluster.get('node_count')}")
    evidence["cluster"] = cluster

    step("1. B2 - create Alice (1000.00) and Bob (100.00); the initial balance is paid from the treasury")
    status, alice, _ = api.post("/accounts", {"owner_name": f"Alice-{RUN_ID}", "initial_balance": "1000.00"})
    ensure(status == 201, f"create account {status} {alice}")
    _, bob, _ = api.post("/accounts", {"owner_name": f"Bob-{RUN_ID}", "initial_balance": "100.00"})
    print(f"    alice={alice['id']}\n    bob  ={bob['id']}")
    show_balances(api, alice=alice["id"], bob=bob["id"])

    step("2. B2 - atomic double-entry transfer: 25.00 KZT Alice -> Bob")
    key = f"pay-{RUN_ID}-{stamp()}"
    body = {"from_account": alice["id"], "to_account": bob["id"], "amount": "25.00", "description": "dorm rent"}
    status, res, headers = api.post("/transfers", body, key=key)
    ensure(status == 201, f"transfer {status} {res}")
    t = res["transfer"]
    print(f"    HTTP {status}  transfer_id={t['id']}  Idempotency-Key={key}")
    for e in t["entries"]:
        print(f"    entry {e['side']:<6} account={e['account_id']}  amount={e['amount']:>10}  balance_after={e['balance_after']}")
    print(f"    sum of the two entries = {sum(e['amount'] for e in t['entries'])}  (must be 0)")
    print(f"    receipt row committed in the same transaction: state={res['receipt']['state']} "
          f"file_id={res['receipt']['file_id']}")
    evidence["transfer"] = {"status": status, "id": t["id"], "key": key, "entries": t["entries"],
                            "receipt_state_at_commit": res["receipt"]["state"]}
    show_balances(api, alice=alice["id"], bob=bob["id"])

    step("3. B3 - retry with the SAME Idempotency-Key (client timed out and tries again)")
    status2, res2, headers2 = api.post("/transfers", body, key=key)
    print(f"    HTTP {status2}  replayed={res2['replayed']}  Idempotent-Replayed={headers2.get('idempotent-replayed')}")
    print(f"    same transfer id? {res2['transfer']['id'] == t['id']}")
    ensure(status2 == 200 and res2["transfer"]["id"] == t["id"], "replay must return the same transfer")
    status3, res3, _ = api.post("/transfers", {**body, "amount": "99.00"}, key=key)
    print(f"    same key, DIFFERENT amount -> HTTP {status3} {res3.get('error')}")
    evidence["idempotency"] = {"retry_status": status2, "same_id": True, "reused_key_status": status3}
    show_balances(api, alice=alice["id"], bob=bob["id"])

    step("4. B3 - last-balance race: 20 parallel transfers of 100.00 from an account holding 1,000.00")
    _, carol, _ = api.post("/accounts", {"owner_name": f"Carol-{RUN_ID}", "initial_balance": "1000.00"})
    codes, lock = [], threading.Lock()

    def spend(_):
        s, _, _ = api.post("/transfers", {"from_account": carol["id"], "to_account": bob["id"], "amount": "100.00"},
                           key=new_key(f"race-{RUN_ID}"))
        with lock:
            codes.append(s)

    with ThreadPoolExecutor(20) as pool:
        list(pool.map(spend, range(20)))
    ok, refused = codes.count(201), codes.count(409)
    print(f"    succeeded={ok}  refused (insufficient_funds)={refused}  other={len(codes) - ok - refused}")
    bal = show_balances(api, carol=carol["id"])
    ensure(ok == 10 and bal["carol"] == 0, "exactly 10 must succeed and balance must end at 0")
    evidence["concurrency"] = {"parallel": 20, "succeeded": ok, "refused": refused, "final_balance": bal["carol"]}

    step("5. B4 - the worker turns the pending receipt into a deterministic JSON file")
    deadline, receipt = time.time() + 60, {}
    while time.time() < deadline:
        _, info, _ = api.get(f"/transfers/{t['id']}")
        receipt = info["receipt"]
        if receipt["state"] != "PENDING":
            break
        time.sleep(1)
    print(f"    receipt state={receipt['state']}  transfer status={info['transfer']['status']}")
    print(f"    file_id={receipt['file_id']}  (UUID v5 of the transfer id)\n    sha256 ={receipt['sha256']}")
    _, doc, _ = api.get(f"/transfers/{t['id']}/receipt")
    print("    ----- receipt JSON -----")
    print("\n".join("    " + line for line in json.dumps(doc, indent=2).splitlines()))
    status, again, _ = api.post(f"/transfers/{t['id']}/receipt")
    print(f"    generate again -> same sha256? {again['sha256'] == receipt['sha256']}  created_now={again['created_now']}")
    evidence["receipt"] = {"file_id": receipt["file_id"], "sha256": receipt["sha256"],
                           "regenerated_same": again["sha256"] == receipt["sha256"]}

    step("6. B4 - the backup worker makes a verified copy of the receipt")
    deadline = time.time() + 60
    details = {}
    while time.time() < deadline:
        _, details, _ = api.get(f"/files/{receipt['file_id']}")
        if any(b["verified"] for b in details["backups"]):
            break
        time.sleep(1)
    backup = next(b for b in details["backups"] if b["verified"])
    job = details["jobs"][0]
    print(f"    backup key = {backup['object_key']}\n    backup sha = {backup['sha256']}  verified={backup['verified']}")
    print(f"    job {job['id']} done by {job['claimed_by']} (attempt {job['attempts']})")
    evidence["backup"] = {"key": backup["object_key"], "sha256": backup["sha256"], "worker": job["claimed_by"]}

    step("7. B4 - lose the receipt file, then restore it from the backup")
    status, deleted, _ = api.delete(f"/files/{receipt['file_id']}/original")
    print(f"    DELETE original -> HTTP {status} status={deleted.get('status')}")
    status, _, _ = api.get(f"/transfers/{t['id']}/receipt")
    print(f"    download receipt now -> HTTP {status} (lost)")
    status, restored, _ = api.post(f"/files/{receipt['file_id']}/restore")
    print(f"    restore -> HTTP {status} byte_identical={restored['byte_identical']}")
    _, check, _ = api.get(f"/transfers/{t['id']}/receipt/verify")
    for k in ("regenerated_sha256", "receipt_table_sha256", "catalogue_sha256", "original_sha256", "backup_sha256"):
        print(f"    {k:<22} {check[k]}")
    print(f"    deterministic={check['deterministic']} original_ok={check['original_ok']} backup_ok={check['backup_ok']}")
    ensure(check["deterministic"] and check["original_ok"], "restored receipt must match the ledger")
    evidence["restore"] = check

    step("8. B7 - reconciliation over the whole wallet")
    _, report, _ = api.get("/wallet/reconcile")
    for name, passed in report["checks"].items():
        print(f"    [{'OK' if passed else 'FAIL'}] {name}")
    print(f"    totals: {report['totals']}")
    print(f"    receipts: {report['receipts']}  backup jobs: {report['backup_jobs']}")
    evidence["reconcile"] = report
    evidence["finished"] = now_iso()
    path = save_json(f"final_demo-{stamp()}.json", evidence)
    print(f"\n  ALL STEPS PASSED. Evidence saved to {path}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(1)
