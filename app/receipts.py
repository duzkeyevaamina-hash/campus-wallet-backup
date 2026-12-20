"""Deterministic JSON receipts, generated from the outbox.

Flow
  1. The transfer transaction inserts receipts(status='PENDING') together with the money
     (app/wallet.py, step 7) - so a committed transfer always has a receipt to make.
  2. A backup worker picks a PENDING receipt (generate_next), renders the JSON, stores it
     through the endterm BackupService (S3 original + SHA-256 catalogue + backup job),
     marks the receipt UPLOADED and the transfer RECEIPT_READY.
  3. The normal backup job copies it to the backup prefix and verifies the hash.

Deterministic: the JSON is built ONLY from data stored in the database (transfer row,
its two ledger entries, the two owners, the RUN_ID) with sorted keys - no clock, no random
value. So:
  * a worker that crashes and runs again produces the same bytes, the same SHA-256 and the
    same file id (UUID v5 of the transfer id) - never a second receipt;
  * after a restore, anyone can regenerate the receipt from the ledger and compare.
"""
from __future__ import annotations

import json
from datetime import timezone
from typing import Any

from .hashing import sha256_bytes
from .service import AppError, BackupService
from .wallet import WalletService, receipt_file_id

RECEIPT_FORMAT = "campus-wallet-receipt/v1"

__all__ = ["ReceiptService", "render_receipt", "receipt_file_id", "RECEIPT_FORMAT"]


def _ts(value: Any) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _kzt(tiyn: int) -> str:
    sign = "-" if tiyn < 0 else ""
    return f"{sign}{abs(tiyn) // 100}.{abs(tiyn) % 100:02d}"


def render_receipt(transfer: dict[str, Any], payer_owner: str, payee_owner: str) -> bytes:
    entries = sorted(transfer["entries"], key=lambda e: (e["amount"], str(e["account_id"])))
    receipt = {
        "format": RECEIPT_FORMAT,
        "run_id": transfer["run_id"],
        "transfer_id": str(transfer["id"]),
        "idempotency_key": transfer["idempotency_key"],
        "created_utc": _ts(transfer["created_at"]),
        "from": {"account_id": str(transfer["from_account"]), "owner": payer_owner},
        "to": {"account_id": str(transfer["to_account"]), "owner": payee_owner},
        "amount": _kzt(transfer["amount"]),
        "amount_tiyn": transfer["amount"],
        "currency": transfer["currency"],
        "description": transfer["description"],
        "ledger_entries": [
            {"account_id": str(e["account_id"]), "direction": e["side"].upper(), "amount_tiyn": e["amount"],
             "balance_after_tiyn": e["balance_after"]}
            for e in entries
        ],
        "ledger_sum_tiyn": sum(e["amount"] for e in entries),
    }
    return (json.dumps(receipt, sort_keys=True, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


class ReceiptService:
    def __init__(self, wallet: WalletService, files: BackupService):
        self.wallet = wallet
        self.files = files

    def _render(self, transfer_id: str) -> tuple[dict[str, Any], bytes]:
        transfer = self.wallet.get_transfer(transfer_id)
        owners = {str(r["id"]): r["owner"] for r in self.wallet.db.query(
            "SELECT id, owner FROM accounts WHERE id IN (%s, %s)",
            (transfer["from_account"], transfer["to_account"]))}
        data = render_receipt(transfer, owners[str(transfer["from_account"])], owners[str(transfer["to_account"])])
        return transfer, data

    def ensure_receipt(self, transfer_id: str) -> dict[str, Any]:
        """Generate + store the receipt if not done yet; safe to call any number of times."""
        transfer, data = self._render(transfer_id)
        digest = sha256_bytes(data)
        file_id = receipt_file_id(str(transfer["id"]))
        stored = self.files.store_generated(file_id, f"receipt-{transfer['id']}.json", data, "application/json")

        def mark(c):
            row = c.execute("SELECT * FROM receipts WHERE transfer_id = %s FOR UPDATE", (transfer["id"],)).fetchone()
            if row is None:  # transfer made before the outbox existed: create the row now
                c.execute("""INSERT INTO receipts (transfer_id, file_id, status, sha256, uploaded_at)
                             VALUES (%s, %s, 'UPLOADED', %s, now())""", (transfer["id"], file_id, digest))
            elif row["status"] == "PENDING":
                c.execute("""UPDATE receipts SET status = 'UPLOADED', sha256 = %s, uploaded_at = now()
                             WHERE transfer_id = %s""", (digest, transfer["id"]))
            elif row["sha256"] != digest:
                raise AppError(500, "receipt_not_deterministic", "Stored receipt hash differs from regenerated one.")
            c.execute("UPDATE transfers SET status = 'RECEIPT_READY' WHERE id = %s", (transfer["id"],))
        self.wallet.db.transaction(mark)
        return {"transfer_id": str(transfer["id"]), "file_id": file_id, "sha256": digest,
                "size_bytes": len(data), "created_now": stored["created"], "backup_job": stored["backup_job"]}

    def generate_next(self) -> dict[str, Any] | None:
        """Worker step: turn the oldest PENDING receipt into a file. None when there is none."""
        pending = self.wallet.pending_receipt_ids(limit=1)
        if not pending:
            return None
        return self.ensure_receipt(pending[0])

    def get_receipt_row(self, transfer_id: str) -> dict[str, Any]:
        self.wallet.get_transfer(transfer_id)  # 400/404 for bad ids
        rows = self.wallet.db.query("""
            SELECT r.*, EXISTS (SELECT 1 FROM backups b WHERE b.file_id = r.file_id AND b.verified) AS backed_up
              FROM receipts r WHERE r.transfer_id = %s""", (transfer_id,))
        if not rows:
            raise AppError(404, "receipt_not_found", "No receipt record for this transfer.")
        row = rows[0]
        row["state"] = "BACKED_UP" if row["backed_up"] else row["status"]  # PENDING -> UPLOADED -> BACKED_UP
        return row

    def verify(self, transfer_id: str) -> dict[str, Any]:
        """Regenerate the receipt from the ledger and compare with every stored copy."""
        row = self.get_receipt_row(transfer_id)
        if row["status"] == "PENDING":
            raise AppError(409, "receipt_pending", "The receipt has not been generated yet.")
        _, data = self._render(transfer_id)
        regenerated = sha256_bytes(data)
        copies = self.files.verify(row["file_id"])  # re-hashes the MinIO original + latest verified backup
        return {
            "transfer_id": transfer_id,
            "run_id": self.wallet.run_id,
            "file_id": row["file_id"],
            "regenerated_sha256": regenerated,
            "receipt_table_sha256": row["sha256"],
            "catalogue_sha256": copies["catalogue_sha256"],
            "original_sha256": copies["original_sha256"],
            "backup_sha256": copies["backup_sha256"],
            "deterministic": regenerated == row["sha256"] == copies["catalogue_sha256"],
            "original_ok": copies["original_ok"],
            "backup_ok": copies["backup_ok"],
        }
