"""Campus Wallet: accounts, double-entry ledger, idempotent transfers, reconciliation.

Money is stored as BIGINT minor units (tiyn: 1 KZT = 100 tiyn), never floats.

A transfer, in ONE database transaction:
  1. look up the idempotency key  -> already there? return the stored transfer (replay)
  2. lock both account rows with SELECT ... FOR UPDATE, always in the same order
     (sorted by id) so two opposite transfers A->B and B->A cannot deadlock
  3. check the payer has enough money (the treasury is the only exception)
  4. INSERT the transfer row (idempotency_key is UNIQUE)
  5. INSERT two ledger entries: -amount (debit, payer) and +amount (credit, payee)
  6. UPDATE both cached balances
  7. INSERT the receipt row as PENDING (outbox): the promise "this transfer gets a
     receipt" commits together with the money, so it can never be forgotten
  COMMIT - either all of it is stored or none of it.
  A worker later turns each PENDING receipt into a JSON file (app/receipts.py).

Why it is safe under concurrency
  * row locks serialise transfers that touch the same account, so two
    parallel withdrawals cannot both see the old balance (no overdraft);
  * the CHECK (balance >= 0) constraint is a second safety net in the database;
  * if the database aborts a transaction (40001 / deadlock / node failure),
    Database.transaction() runs the whole function again; step 1 makes the
    retry return the first result instead of moving the money twice.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any

import psycopg

from .db import Database
from .schema import TREASURY_ACCOUNT_ID
from .service import AppError

MAX_AMOUNT = 10**12  # 10 billion KZT in tiyn - a sanity limit
# read-only consistent snapshot without YugabyteDB read restarts (see reconcile)
SNAPSHOT_READ = "SERIALIZABLE READ ONLY DEFERRABLE"

RECEIPT_NAMESPACE = uuid.UUID("6f1d2b1e-6a43-4c55-9c39-2b7a0f6b1c11")  # fixed forever


def receipt_file_id(transfer_id: str) -> str:
    """UUID v5 = hash of (namespace, transfer id): always the same id for one transfer."""
    return str(uuid.uuid5(RECEIPT_NAMESPACE, str(transfer_id)))
_KEY_RE = re.compile(r"^[A-Za-z0-9._:\-]{8,128}$")
_UUID_ANY = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _check_uuid(value: Any, field: str) -> str:
    text = str(value or "").lower()
    if not _UUID_ANY.match(text):
        raise AppError(400, "invalid_" + field, f"{field} must be a UUID.")
    return text


def request_hash(from_account: str, to_account: str, amount: int, currency: str, description: str) -> str:
    """Fingerprint of WHAT was asked. Same key + different fingerprint = client bug -> 409."""
    canonical = json.dumps({"from": from_account, "to": to_account, "amount": amount,
                            "currency": currency, "description": description},
                           sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


class WalletService:
    def __init__(self, db: Database, currency: str = "KZT", run_id: str = "local"):
        self.db = db
        self.currency = currency
        self.run_id = run_id

    # ------------------------------------------------------------------ accounts
    def create_account(self, owner: str, initial_balance: int = 0) -> dict[str, Any]:
        """initial_balance (tiyn) is paid in as a normal top-up from the treasury, with a fixed
        Idempotency-Key, so the money still has a source and the ledger stays balanced."""
        if isinstance(initial_balance, bool) or not isinstance(initial_balance, int) or initial_balance < 0:
            raise AppError(400, "invalid_initial_balance", "initial_balance must be 0 or more.")
        acc = self._insert_account(owner)
        if initial_balance:
            self.topup(f"initial-{acc['id']}", str(acc["id"]), initial_balance)
            return self.get_account(str(acc["id"]))
        return acc

    def list_accounts(self, limit: int = 200) -> list[dict[str, Any]]:
        return self.db.query("SELECT * FROM accounts WHERE NOT is_system ORDER BY created_at LIMIT %s", (limit,))

    def _insert_account(self, owner: str) -> dict[str, Any]:
        owner = (owner or "").strip()
        if not 1 <= len(owner) <= 100:
            raise AppError(400, "invalid_owner", "owner must be 1-100 characters.")
        account_id = str(uuid.uuid4())  # chosen BEFORE the transaction, so a retry inserts the same row

        def tx(c):
            c.execute("""INSERT INTO accounts (id, owner, currency) VALUES (%s, %s, %s)
                         ON CONFLICT (id) DO NOTHING""", (account_id, owner, self.currency))
            return c.execute("SELECT * FROM accounts WHERE id = %s", (account_id,)).fetchone()
        return self.db.transaction(tx)

    def get_account(self, account_id: str) -> dict[str, Any]:
        account_id = _check_uuid(account_id, "account_id")

        def tx(c):
            acc = c.execute("SELECT * FROM accounts WHERE id = %s", (account_id,)).fetchone()
            if acc is None:
                return None
            ledger = c.execute("SELECT COALESCE(SUM(amount), 0) AS s, COUNT(*) AS n FROM ledger_entries "
                               "WHERE account_id = %s", (account_id,)).fetchone()
            return {**acc, "ledger_balance": int(ledger["s"]), "entry_count": int(ledger["n"])}
        acc = self.db.transaction(tx, isolation="REPEATABLE READ")
        if acc is None:
            raise AppError(404, "account_not_found", f"No account {account_id}.")
        return acc

    def list_entries(self, account_id: str, limit: int = 100) -> list[dict[str, Any]]:
        self.get_account(account_id)
        return self.db.query("""SELECT * FROM ledger_entries WHERE account_id = %s
                                ORDER BY created_at DESC, id LIMIT %s""", (account_id, limit))

    # ------------------------------------------------------------------ transfers
    def transfer(self, idempotency_key: str | None, from_account: Any, to_account: Any, amount: Any,
                 description: str = "") -> tuple[dict[str, Any], bool]:
        """Returns (transfer with its entries, replayed). replayed=True means this key was
        already used with the same request and nothing new was written."""
        # ---- validate the request before touching the database ----
        if not idempotency_key:
            raise AppError(400, "missing_idempotency_key", "Send an Idempotency-Key header (8-128 chars).")
        if not _KEY_RE.match(idempotency_key):
            raise AppError(400, "invalid_idempotency_key", "Idempotency-Key: 8-128 chars of A-Z a-z 0-9 . _ : -")
        src = _check_uuid(from_account, "from_account")
        dst = _check_uuid(to_account, "to_account")
        if src == dst:
            raise AppError(400, "same_account", "from_account and to_account must differ.")
        if isinstance(amount, bool) or not isinstance(amount, int):
            raise AppError(400, "invalid_amount", "amount must be an integer number of tiyn (1 KZT = 100).")
        if not 0 < amount <= MAX_AMOUNT:
            raise AppError(400, "invalid_amount", f"amount must be between 1 and {MAX_AMOUNT} tiyn.")
        description = (description or "").strip()[:200]
        fingerprint = request_hash(src, dst, amount, self.currency, description)
        transfer_id = str(uuid.uuid4())  # fixed before the first try: a retry reuses it

        def tx(c: psycopg.Connection):
            # 1. idempotency: has this key been used already?
            existing = c.execute("SELECT * FROM transfers WHERE idempotency_key = %s",
                                 (idempotency_key,)).fetchone()
            if existing is not None:
                if existing["request_hash"] != fingerprint:
                    raise AppError(409, "idempotency_key_reused",
                                   "This Idempotency-Key was already used for a DIFFERENT transfer.")
                return existing["id"], True

            # 2. lock both accounts, always in sorted order -> no deadlock between A->B and B->A
            locked = {}
            for acc_id in sorted((src, dst)):
                row = c.execute("SELECT * FROM accounts WHERE id = %s FOR UPDATE", (acc_id,)).fetchone()
                if row is None:
                    raise AppError(404, "account_not_found", f"No account {acc_id}.")
                locked[acc_id] = row
            payer, payee = locked[src], locked[dst]
            if payer["currency"] != payee["currency"]:
                raise AppError(400, "currency_mismatch", "Both accounts must use the same currency.")

            # 3. enough money? (we hold the lock, so nobody can change the balance meanwhile)
            if not payer["is_system"] and payer["balance"] < amount:
                raise AppError(409, "insufficient_funds",
                               f"Balance {payer['balance']} tiyn is less than {amount} tiyn.")

            # 4. the transfer row; UNIQUE(idempotency_key) stops a parallel duplicate
            c.execute("""INSERT INTO transfers (id, run_id, idempotency_key, request_hash, from_account, to_account,
                                                amount, currency, description, status)
                         VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'RECEIPT_PENDING')""",
                      (transfer_id, self.run_id, idempotency_key, fingerprint, src, dst, amount,
                       payer["currency"], description))

            # 5. double entry: the two rows always sum to zero
            payer_after = payer["balance"] - amount
            payee_after = payee["balance"] + amount
            c.execute("""INSERT INTO ledger_entries (id, transfer_id, account_id, side, amount, balance_after)
                         VALUES (%s, %s, %s, 'debit', %s, %s), (%s, %s, %s, 'credit', %s, %s)""",
                      (str(uuid.uuid4()), transfer_id, src, -amount, payer_after,
                       str(uuid.uuid4()), transfer_id, dst, amount, payee_after))

            # 6. cached balances
            c.execute("UPDATE accounts SET balance = %s WHERE id = %s", (payer_after, src))
            c.execute("UPDATE accounts SET balance = %s WHERE id = %s", (payee_after, dst))

            # 7. outbox: the pending receipt commits with the money (a worker generates the file)
            c.execute("INSERT INTO receipts (transfer_id, file_id, status) VALUES (%s, %s, 'PENDING')",
                      (transfer_id, receipt_file_id(transfer_id)))
            return transfer_id, False

        stored_id, replayed = self.db.transaction(tx, retry_unique=True)
        return self.get_transfer(stored_id), replayed

    def topup(self, idempotency_key: str | None, account_id: Any, amount: Any) -> tuple[dict[str, Any], bool]:
        """Add money = a normal transfer from the treasury account."""
        return self.transfer(idempotency_key, TREASURY_ACCOUNT_ID, account_id, amount, "top-up")

    def get_transfer(self, transfer_id: str) -> dict[str, Any]:
        transfer_id = _check_uuid(transfer_id, "transfer_id")

        def tx(c):
            t = c.execute("SELECT * FROM transfers WHERE id = %s", (transfer_id,)).fetchone()
            if t is None:
                return None
            entries = c.execute("""SELECT * FROM ledger_entries WHERE transfer_id = %s
                                   ORDER BY amount""", (transfer_id,)).fetchall()  # debit first
            return {**t, "entries": entries}
        t = self.db.transaction(tx, isolation="REPEATABLE READ")
        if t is None:
            raise AppError(404, "transfer_not_found", f"No transfer {transfer_id}.")
        return t

    def get_transfer_by_key(self, idempotency_key: str) -> dict[str, Any]:
        rows = self.db.query("SELECT id FROM transfers WHERE idempotency_key = %s", (idempotency_key,))
        if not rows:
            raise AppError(404, "transfer_not_found", "No transfer with this Idempotency-Key.")
        return self.get_transfer(str(rows[0]["id"]))

    def transfers_without_receipt_record(self, limit: int = 1000) -> list[str]:
        """Only possible for data written by an older version (before the outbox existed)."""
        rows = self.db.query("""SELECT t.id FROM transfers t LEFT JOIN receipts r ON r.transfer_id = t.id
                                WHERE r.transfer_id IS NULL LIMIT %s""", (limit,))
        return [str(r["id"]) for r in rows]

    def pending_receipt_ids(self, limit: int = 1000) -> list[str]:
        rows = self.db.query("""SELECT transfer_id FROM receipts WHERE status = 'PENDING'
                                ORDER BY created_at LIMIT %s""", (limit,))
        return [str(r["transfer_id"]) for r in rows]

    # ------------------------------------------------------------------ reconciliation
    def reconcile(self) -> dict[str, Any]:
        """Check every money invariant on ONE consistent read-only snapshot."""
        def tx(c):
            bad_balances = c.execute("""
                SELECT a.id, a.owner, a.balance, COALESCE(SUM(e.amount), 0) AS ledger_balance
                  FROM accounts a LEFT JOIN ledger_entries e ON e.account_id = a.id
                 GROUP BY a.id, a.owner, a.balance
                HAVING a.balance <> COALESCE(SUM(e.amount), 0)""").fetchall()
            bad_transfers = c.execute("""
                SELECT t.id, t.amount, COUNT(e.id) AS entries, COALESCE(SUM(e.amount), 0) AS entry_sum,
                       COALESCE(SUM(CASE WHEN e.amount > 0 THEN e.amount ELSE 0 END), 0) AS credited
                  FROM transfers t LEFT JOIN ledger_entries e ON e.transfer_id = t.id
                 GROUP BY t.id, t.amount
                HAVING COUNT(e.id) <> 2 OR COALESCE(SUM(e.amount), 0) <> 0
                    OR COALESCE(SUM(CASE WHEN e.amount > 0 THEN e.amount ELSE 0 END), 0) <> t.amount""").fetchall()
            negative = c.execute("SELECT id, owner, balance FROM accounts WHERE NOT is_system AND balance < 0").fetchall()
            totals = c.execute("""
                SELECT (SELECT COUNT(*) FROM accounts)        AS accounts,
                       (SELECT COUNT(*) FROM transfers)       AS transfers,
                       (SELECT COUNT(*) FROM ledger_entries)  AS ledger_entries,
                       (SELECT COUNT(*) FROM receipts)        AS receipts,
                       (SELECT COALESCE(SUM(balance), 0) FROM accounts)       AS sum_balances,
                       (SELECT COALESCE(SUM(amount), 0) FROM ledger_entries)  AS sum_entries""").fetchone()
            missing_receipts = c.execute("""
                SELECT COUNT(*) AS n FROM transfers t LEFT JOIN receipts r ON r.transfer_id = t.id
                 WHERE r.transfer_id IS NULL""").fetchone()["n"]
            pending_receipts = c.execute("SELECT COUNT(*) AS n FROM receipts WHERE status = 'PENDING'").fetchone()["n"]
            unverified_receipts = c.execute("""
                SELECT COUNT(*) AS n FROM receipts r
                 WHERE r.status = 'UPLOADED'
                   AND NOT EXISTS (SELECT 1 FROM backups b WHERE b.file_id = r.file_id AND b.verified)""").fetchone()["n"]
            return bad_balances, bad_transfers, negative, totals, missing_receipts, pending_receipts, unverified_receipts

        # One consistent snapshot. On YugabyteDB a multi-statement REPEATABLE READ snapshot can fail with
        # "Restart read required" (40001, clock skew) while other transactions keep writing; the docs recommend
        # SERIALIZABLE READ ONLY DEFERRABLE for such read-only checks: it waits out the max clock skew
        # (~500 ms) once and then reads without restarts. Works the same on plain PostgreSQL.
        bad_balances, bad_transfers, negative, totals, missing, pending, unverified = self.db.transaction(
            tx, isolation=SNAPSHOT_READ)
        totals = {k: int(v) for k, v in totals.items()}
        checks = {
            "cached_balance_equals_ledger": not bad_balances,
            "every_transfer_has_two_entries_summing_to_zero": not bad_transfers,
            "no_negative_user_balance": not negative,
            "sum_of_all_balances_is_zero": totals["sum_balances"] == 0,
            "sum_of_all_entries_is_zero": totals["sum_entries"] == 0,
            "every_transfer_has_a_receipt_record": int(missing) == 0,
        }
        return {
            "ok": all(checks.values()),
            "checks": checks,
            "totals": totals,
            "run_id": self.run_id,
            "receipts": {"pending_generation": int(pending), "uploaded_without_verified_backup": int(unverified)},
            "problems": {
                "balance_mismatches": bad_balances[:20],
                "broken_transfers": bad_transfers[:20],
                "negative_balances": negative[:20],
            },
        }

    def snapshot(self) -> dict[str, Any]:
        """Counts + a SHA-256 digest of the whole ledger. Taken before and after a redeploy:
        equal digests prove that no entry was lost or changed."""
        def tx(c):
            h = hashlib.sha256()
            rows = c.execute("SELECT id, transfer_id, account_id, amount FROM ledger_entries ORDER BY id").fetchall()
            for r in rows:
                h.update(f"{r['id']}|{r['transfer_id']}|{r['account_id']}|{r['amount']}\n".encode())
            counts = c.execute("""
                SELECT (SELECT COUNT(*) FROM accounts) AS accounts, (SELECT COUNT(*) FROM transfers) AS transfers,
                       (SELECT COUNT(*) FROM receipts) AS receipts, (SELECT COUNT(*) FROM files) AS files,
                       (SELECT COUNT(*) FROM backups WHERE verified) AS verified_backups""").fetchone()
            return {**{k: int(v) for k, v in counts.items()}, "ledger_entries": len(rows),
                    "ledger_sha256": h.hexdigest()}
        return self.db.transaction(tx, isolation=SNAPSHOT_READ)

    def cluster_info(self) -> dict[str, Any]:
        """Which YugabyteDB nodes the database reports (yb_servers() exists only in YugabyteDB)."""
        try:
            nodes = self.db.query("SELECT host, port, node_type, zone FROM yb_servers() ORDER BY host")
            return {"database": "yugabytedb", "nodes": nodes, "node_count": len(nodes)}
        except psycopg.Error:
            version = self.db.query("SELECT version() AS v")[0]["v"]
            return {"database": "postgresql", "version": version, "nodes": [], "node_count": 1}
