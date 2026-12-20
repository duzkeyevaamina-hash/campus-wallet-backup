"""B7 integration suite: the REAL running stack over HTTP
(API + 2 workers + MinIO + 3-node YugabyteDB).

    docker compose exec api pytest -m integration -v
"""
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

API = os.getenv("API_URL", "http://localhost:8000")
RUN_ID = os.getenv("RUN_ID", "")
AUTH = {"X-Admin-Token": os.getenv("ADMIN_TOKEN", "")}
pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def stack_is_up():
    try:
        health = requests.get(f"{API}/health", timeout=3).json()
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"API not reachable at {API}: {exc}")
    if health.get("mode") != "integrated":
        pytest.skip("stack runs in endterm mode (no DATABASE_URL)")


def key():
    return "it-" + uuid.uuid4().hex


def account(owner, initial="0"):
    r = requests.post(f"{API}/accounts", json={"owner_name": owner, "initial_balance": initial},
                      headers=AUTH, timeout=30)
    assert r.status_code == 201, r.text
    return r.json()["id"]


def transfer(src, dst, amount, k=None):
    return requests.post(f"{API}/transfers", json={"from_account": src, "to_account": dst, "amount": amount},
                         headers={**AUTH, "Idempotency-Key": k or key()}, timeout=30)


def balance(acc_id):
    return requests.get(f"{API}/accounts/{acc_id}", timeout=10).json()["balance"]


def test_transfer_idempotent_retry_and_receipt_backup():
    alice, bob = account("it-alice", "1000.00"), account("it-bob")
    k = key()
    first = transfer(alice, bob, "42.00", k)
    assert first.status_code == 201, first.text
    body = first.json()
    assert body["run_id"] == RUN_ID or not RUN_ID
    assert sum(e["amount"] for e in body["transfer"]["entries"]) == 0
    assert body["receipt"]["state"] in ("PENDING", "UPLOADED", "BACKED_UP")  # outbox row committed with it
    retry = transfer(alice, bob, "42.00", k)
    assert retry.status_code == 200 and retry.headers["Idempotent-Replayed"] == "true"
    assert retry.json()["transfer"]["id"] == body["transfer"]["id"]
    assert transfer(alice, bob, "1.00", k).status_code == 409        # same key, different body
    assert (balance(alice), balance(bob)) == (95_800, 4_200)

    tid, file_id = body["transfer"]["id"], body["receipt"]["file_id"]
    deadline = time.time() + 60
    while time.time() < deadline:                                     # worker: receipt -> file -> backup
        receipt = requests.get(f"{API}/transfers/{tid}", timeout=10).json()["receipt"]
        if receipt["state"] == "BACKED_UP":
            break
        time.sleep(1)
    else:
        pytest.fail(f"receipt was not generated and backed up within 60 s: {receipt}")
    doc = requests.get(f"{API}/transfers/{tid}/receipt", timeout=10).json()
    assert doc["transfer_id"] == tid and doc["ledger_sum_tiyn"] == 0 and len(doc["ledger_entries"]) == 2
    assert requests.delete(f"{API}/files/{file_id}/original", headers=AUTH, timeout=10).status_code == 200
    assert requests.get(f"{API}/transfers/{tid}/receipt", timeout=10).status_code == 404
    assert requests.post(f"{API}/files/{file_id}/restore", headers=AUTH, timeout=10).json()["byte_identical"] is True
    check = requests.get(f"{API}/transfers/{tid}/receipt/verify", timeout=10).json()
    assert check["deterministic"] and check["original_ok"] and check["backup_ok"]


def test_concurrent_transfers_cannot_overdraw():
    payer, payee = account("it-payer", "500.00"), account("it-payee")
    with ThreadPoolExecutor(15) as pool:
        codes = list(pool.map(lambda _: transfer(payer, payee, "50.00").status_code, range(15)))
    assert codes.count(201) == 10 and codes.count(409) == 5
    assert balance(payer) == 0 and balance(payee) == 50_000


@pytest.mark.parametrize("payload,headers,status", [
    ({"from_account": "x", "to_account": "y", "amount": 1}, {"Idempotency-Key": "it-bad-uuid-1"}, 400),
    ({"from_account": str(uuid.uuid4()), "to_account": str(uuid.uuid4()), "amount": 1},
     {"Idempotency-Key": "it-unknown-acc"}, 404),
    ({"from_account": str(uuid.uuid4()), "to_account": str(uuid.uuid4()), "amount": 1}, {}, 400),
    ({"from_account": str(uuid.uuid4()), "to_account": str(uuid.uuid4()), "amount": -5},
     {"Idempotency-Key": "it-negative-1"}, 400),
], ids=["bad-uuid", "unknown-account", "no-key", "negative"])
def test_invalid_transfers_fail_clearly(payload, headers, status):
    r = requests.post(f"{API}/transfers", json=payload, headers={**AUTH, **headers}, timeout=10)
    assert r.status_code == status and "error" in r.json()


def test_last_balance_race_only_one_wins():
    """The lab's race: 100.00 on the account, two different keys each try to send 80.00."""
    poor, r1, r2 = account("it-poor", "100.00"), account("it-r1"), account("it-r2")
    with ThreadPoolExecutor(2) as pool:
        codes = sorted(pool.map(lambda dst: transfer(poor, dst, "80.00").status_code, [r1, r2]))
    assert codes == [201, 409] and balance(poor) == 2_000


def test_writes_need_the_admin_token():
    if not AUTH["X-Admin-Token"]:
        pytest.skip("ADMIN_TOKEN not set")
    r = requests.post(f"{API}/accounts", json={"owner_name": "intruder"}, timeout=10)
    assert r.status_code == 401


def test_reconciliation_passes_on_live_data():
    report = requests.get(f"{API}/wallet/reconcile", timeout=60).json()
    assert report["ok"] is True, report["problems"]
    assert report["totals"]["sum_balances"] == 0 and report["totals"]["sum_entries"] == 0
