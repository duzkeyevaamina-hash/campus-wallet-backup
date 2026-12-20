"""Wallet tests: atomic double-entry, idempotency, concurrency, receipts, reconciliation, leases.

Need a real database (TEST_DATABASE_URL); inside the api container they run against the
`campus_test` database in the YugabyteDB cluster:
    docker compose exec api pytest tests/test_wallet.py -v
"""
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.pg_catalogue import PgCatalogue
from app.receipts import ReceiptService, receipt_file_id, render_receipt
from app.schema import TREASURY_ACCOUNT_ID
from app.service import AppError, BackupService
from app.wallet import WalletService
from app.worker import process_one
from tests.fakes import FakeStorage


@pytest.fixture
def wallet(clean_db):
    return WalletService(clean_db)


@pytest.fixture
def files(clean_db):
    return BackupService(FakeStorage(), PgCatalogue(clean_db), "campus-originals", "campus-backups",
                         max_upload_bytes=1024 * 1024, auto_backup=True)


@pytest.fixture
def receipts(wallet, files):
    return ReceiptService(wallet, files)


def key() -> str:
    return "test-" + uuid.uuid4().hex


def funded(wallet, owner="alice", amount=100_000):
    acc = wallet.create_account(owner)
    wallet.topup(key(), acc["id"], amount)
    return wallet.get_account(str(acc["id"]))


# ---------------- B2: atomic double-entry transfer ----------------
def test_transfer_moves_money_with_two_entries(wallet):
    alice, bob = funded(wallet, "alice", 10_000), wallet.create_account("bob")
    t, replayed = wallet.transfer(key(), alice["id"], bob["id"], 2_500, "lunch")
    assert replayed is False
    debit, credit = t["entries"]  # sorted by amount: debit first
    assert (debit["side"], debit["amount"], debit["balance_after"]) == ("debit", -2_500, 7_500)
    assert (credit["side"], credit["amount"], credit["balance_after"]) == ("credit", 2_500, 2_500)
    assert debit["amount"] + credit["amount"] == 0
    a, b = wallet.get_account(str(alice["id"])), wallet.get_account(str(bob["id"]))
    assert (a["balance"], b["balance"]) == (7_500, 2_500)
    assert a["balance"] == a["ledger_balance"] and b["balance"] == b["ledger_balance"]


def test_insufficient_funds_writes_nothing(wallet):
    alice, bob = funded(wallet, "alice", 1_000), wallet.create_account("bob")
    with pytest.raises(AppError) as err:
        wallet.transfer(key(), alice["id"], bob["id"], 1_001)
    assert (err.value.status, err.value.code) == (409, "insufficient_funds")
    assert wallet.get_account(str(alice["id"]))["balance"] == 1_000
    assert wallet.reconcile()["totals"]["transfers"] == 1  # only the top-up


@pytest.mark.parametrize("amount,code", [(0, "invalid_amount"), (-5, "invalid_amount"), ("100", "invalid_amount"),
                                         (1.5, "invalid_amount"), (True, "invalid_amount")])
def test_invalid_amounts_rejected(wallet, amount, code):
    alice, bob = funded(wallet), wallet.create_account("bob")
    with pytest.raises(AppError) as err:
        wallet.transfer(key(), alice["id"], bob["id"], amount)
    assert (err.value.status, err.value.code) == (400, code)


def test_bad_requests_fail_clearly(wallet):
    alice = funded(wallet)
    with pytest.raises(AppError) as e1:
        wallet.transfer(None, alice["id"], TREASURY_ACCOUNT_ID, 10)
    assert e1.value.code == "missing_idempotency_key"
    with pytest.raises(AppError) as e2:
        wallet.transfer(key(), alice["id"], alice["id"], 10)
    assert e2.value.code == "same_account"
    with pytest.raises(AppError) as e3:
        wallet.transfer(key(), alice["id"], str(uuid.uuid4()), 10)
    assert (e3.value.status, e3.value.code) == (404, "account_not_found")
    with pytest.raises(AppError) as e4:
        wallet.transfer(key(), "not-a-uuid", alice["id"], 10)
    assert e4.value.status == 400


# ---------------- B3: idempotency ----------------
def test_same_key_returns_same_transfer(wallet):
    alice, bob = funded(wallet, "alice", 10_000), wallet.create_account("bob")
    k = key()
    first, r1 = wallet.transfer(k, alice["id"], bob["id"], 1_000)
    second, r2 = wallet.transfer(k, alice["id"], bob["id"], 1_000)
    assert (r1, r2) == (False, True)
    assert first["id"] == second["id"]
    assert wallet.get_account(str(alice["id"]))["balance"] == 9_000  # charged once


def test_same_key_different_body_is_rejected(wallet):
    alice, bob = funded(wallet, "alice", 10_000), wallet.create_account("bob")
    k = key()
    wallet.transfer(k, alice["id"], bob["id"], 1_000)
    with pytest.raises(AppError) as err:
        wallet.transfer(k, alice["id"], bob["id"], 2_000)
    assert (err.value.status, err.value.code) == (409, "idempotency_key_reused")


def test_parallel_retries_with_one_key_create_one_transfer(wallet):
    alice, bob = funded(wallet, "alice", 10_000), wallet.create_account("bob")
    k = key()
    with ThreadPoolExecutor(10) as pool:
        results = list(pool.map(lambda _: wallet.transfer(k, alice["id"], bob["id"], 700), range(10)))
    assert len({str(t["id"]) for t, _ in results}) == 1
    assert sum(1 for _, replayed in results if not replayed) == 1
    assert wallet.get_account(str(alice["id"]))["balance"] == 9_300


# ---------------- B3: concurrency control ----------------
def test_concurrent_transfers_cannot_overdraw(wallet):
    alice, bob = funded(wallet, "alice", 1_000), wallet.create_account("bob")
    ok, refused, lock = [], [], threading.Lock()

    def attempt(_):
        try:
            wallet.transfer(key(), alice["id"], bob["id"], 100)
            with lock:
                ok.append(1)
        except AppError as exc:
            assert exc.code == "insufficient_funds"
            with lock:
                refused.append(1)

    with ThreadPoolExecutor(20) as pool:
        list(pool.map(attempt, range(30)))
    assert (len(ok), len(refused)) == (10, 20)          # exactly 1000 / 100 succeed
    assert wallet.get_account(str(alice["id"]))["balance"] == 0
    assert wallet.reconcile()["ok"] is True


def test_opposite_transfers_do_not_deadlock(wallet):
    a, b = funded(wallet, "a", 50_000), funded(wallet, "b", 50_000)

    def move(i):
        src, dst = (a, b) if i % 2 else (b, a)
        wallet.transfer(key(), src["id"], dst["id"], 10)

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(move, range(80)))
    report = wallet.reconcile()
    assert report["ok"] is True
    assert wallet.get_account(str(a["id"]))["balance"] + wallet.get_account(str(b["id"]))["balance"] == 100_000


# ---------------- B4: deterministic receipt + backup/restore ----------------
def test_receipt_is_deterministic(wallet):
    alice, bob = funded(wallet), wallet.create_account("bob")
    t, _ = wallet.transfer(key(), alice["id"], bob["id"], 12_345, "books")
    again = wallet.get_transfer(str(t["id"]))
    assert render_receipt(t, "alice", "bob") == render_receipt(again, "alice", "bob")
    import json
    receipt = json.loads(render_receipt(t, "alice", "bob"))
    assert receipt["amount"] == "123.45" and receipt["transfer_id"] == str(t["id"])
    assert receipt["run_id"] == "local" and receipt["ledger_sum_tiyn"] == 0
    assert [e["direction"] for e in receipt["ledger_entries"]] == ["DEBIT", "CREDIT"]


def test_receipt_stored_backed_up_and_restored(wallet, files, receipts):
    alice, bob = funded(wallet), wallet.create_account("bob")
    t, _ = wallet.transfer(key(), alice["id"], bob["id"], 5_000)
    r1 = receipts.ensure_receipt(str(t["id"]))
    r2 = receipts.ensure_receipt(str(t["id"]))           # idempotent
    assert r1["file_id"] == r2["file_id"] == receipt_file_id(str(t["id"]))
    assert r1["sha256"] == r2["sha256"] and r2["created_now"] is False

    while process_one(files, "w1", 60, 3):                 # worker backs up the top-up and transfer receipts
        pass
    check = receipts.verify(str(t["id"]))
    assert check["deterministic"] and check["original_ok"] and check["backup_ok"]

    files.delete_original(r1["file_id"])                   # lose the receipt file
    restored = files.restore(r1["file_id"])
    assert restored["byte_identical"] is True
    assert receipts.verify(str(t["id"]))["regenerated_sha256"] == restored["restored_sha256"]


def test_pending_receipt_commits_with_the_transfer(wallet, receipts):
    alice, bob = funded(wallet), wallet.create_account("bob")
    t, _ = wallet.transfer(key(), alice["id"], bob["id"], 700)
    row = wallet.db.query("SELECT * FROM receipts WHERE transfer_id = %s", (t["id"],))[0]
    assert row["status"] == "PENDING" and row["file_id"] == receipt_file_id(str(t["id"]))
    assert t["status"] == "RECEIPT_PENDING"
    with pytest.raises(AppError):                      # a failed transfer leaves no receipt behind
        wallet.transfer(key(), bob["id"], alice["id"], 10**9)
    assert wallet.reconcile()["checks"]["every_transfer_has_a_receipt_record"] is True
    while receipts.generate_next():                    # what the worker does
        pass
    assert wallet.get_transfer(str(t["id"]))["status"] == "RECEIPT_READY"
    assert wallet.pending_receipt_ids() == []


def test_initial_balance_comes_from_the_treasury(wallet):
    acc = wallet.create_account("dana", initial_balance=100_000)
    assert acc["balance"] == 100_000 and acc["ledger_balance"] == 100_000
    assert wallet.reconcile()["totals"]["sum_balances"] == 0


# ---------------- B5: lease recovery with fencing ----------------
def test_crashed_worker_job_is_reclaimed_and_fenced(wallet, files, receipts):
    alice, bob = funded(wallet), wallet.create_account("bob")
    t, _ = wallet.transfer(key(), alice["id"], bob["id"], 100)
    cat = files.catalogue
    file_id = receipts.ensure_receipt(str(t["id"]))["file_id"]
    cat.db.transaction(lambda c: c.execute("UPDATE backup_jobs SET status = 'done' WHERE file_id <> %s", (file_id,)))

    dead = cat.claim_next_job("worker-1", lease_seconds=60)  # worker-1 claims ... and "crashes"
    assert dead["file_id"] == file_id and cat.claim_next_job("worker-2", 60) is None  # lease still valid
    taken = cat.claim_next_job("worker-2", lease_seconds=-1)  # lease expired -> worker-2 takes over
    assert taken["id"] == dead["id"] and taken["attempts"] == 2
    assert cat.finish_job(dead["id"], "done", None, "worker-1", 1) is False  # zombie is fenced off
    assert files.run_backup(file_id)["verified"] is True
    assert cat.finish_job(taken["id"], "done", None, "worker-2", 2) is True


# ---------------- B7: reconciliation ----------------
def test_reconcile_ok_and_detects_tampering(wallet):
    alice, bob = funded(wallet), wallet.create_account("bob")
    wallet.transfer(key(), alice["id"], bob["id"], 300)
    report = wallet.reconcile()
    assert report["ok"] is True and report["totals"]["sum_balances"] == 0
    wallet.db.transaction(lambda c: c.execute("UPDATE accounts SET balance = balance + 1 WHERE id = %s",
                                              (bob["id"],)))
    bad = wallet.reconcile()
    assert bad["ok"] is False
    assert bad["checks"]["cached_balance_equals_ledger"] is False
    assert bad["checks"]["sum_of_all_balances_is_zero"] is False


def test_snapshot_digest_is_stable(wallet):
    alice, bob = funded(wallet), wallet.create_account("bob")
    wallet.transfer(key(), alice["id"], bob["id"], 300)
    assert wallet.snapshot() == wallet.snapshot()
