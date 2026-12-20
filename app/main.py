"""HTTP API (FastAPI). Open http://localhost:8000/docs for the Swagger UI.

Endterm routes (/files ...) are unchanged. Final-project routes:
  /accounts, /transfers (Idempotency-Key header), /ledger/{id}, /transfers/{id}/receipt,
  /wallet/reconcile, /wallet/snapshot, /cluster

Every write (POST/DELETE) needs the X-Admin-Token header when ADMIN_TOKEN is set.
Money in requests is a string in KZT with up to 2 decimals ("25.00"); it is stored as
integer tiyn (1 KZT = 100 tiyn), so responses also show *_tiyn integers.
"""
from __future__ import annotations

import hmac
import logging
import re
from contextlib import asynccontextmanager
from decimal import Decimal
from functools import lru_cache
from typing import Any

from fastapi import Depends, FastAPI, File, Header, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel

from .config import load_settings
from .factory import Services, build_services
from .service import AppError

log = logging.getLogger("api")


@lru_cache
def get_services() -> Services:
    return build_services(load_settings())


def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
    expected = load_settings().admin_token
    if expected and not hmac.compare_digest((x_admin_token or "").encode(), expected.encode()):
        raise AppError(401, "admin_token_required", "Send the correct X-Admin-Token header.")


ADMIN = [Depends(require_admin)]
_MONEY_RE = re.compile(r"^\d{1,12}(\.\d{1,2})?$")


def parse_money(value: Any, field: str = "amount") -> int:
    """'25.00' -> 2500 tiyn; 25 -> 2500 tiyn. Floats are refused (25.1 is not exact in binary)."""
    if isinstance(value, bool) or value is None:
        raise AppError(400, f"invalid_{field}", f"{field} must be a string like \"25.00\".")
    if isinstance(value, int):
        return value * 100
    if isinstance(value, str) and _MONEY_RE.match(value.strip()):
        return int(Decimal(value.strip()) * 100)
    raise AppError(400, f"invalid_{field}", f"{field} must be a string like \"25.00\" (max 2 decimals).")


def kzt(tiyn: int) -> str:
    return f"{'-' if tiyn < 0 else ''}{abs(tiyn) // 100}.{abs(tiyn) % 100:02d}"


def get_service():  # endterm name, kept for compatibility
    return get_services().files


def wallet_services():
    s = get_services()
    if s.wallet is None:
        raise AppError(503, "wallet_disabled", "Wallet needs DATABASE_URL (YugabyteDB). Running in endterm mode.")
    return s.wallet, s.receipts


@asynccontextmanager
async def lifespan(_: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    get_services()  # fail fast at startup if config is wrong
    yield


app = FastAPI(title="Campus Wallet - wallet, receipts, backup & recovery", version="2.0.0", lifespan=lifespan)


@app.exception_handler(AppError)
async def app_error_handler(_: Request, exc: AppError) -> JSONResponse:
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.message})


@app.get("/health")
def health() -> dict:
    s = get_services()
    svc = s.files
    out = {
        "status": "ok",
        "originals_bucket": svc.storage.ping(svc.originals_bucket),
        "backup_bucket": svc.storage.ping(svc.backup_bucket),
        "mode": "integrated" if s.db else "endterm-sqlite",
        "run_id": load_settings().run_id,
    }
    if s.db is not None:
        out["database"] = s.db.ping()
        if not out["database"]:
            out["status"] = "degraded"
    return out


# ============================================================ endterm: files
@app.post("/files", status_code=201, dependencies=ADMIN)
async def upload_file(file: UploadFile = File(...), auto_backup: bool | None = None) -> dict:
    svc = get_service()
    data = await file.read(svc.max_upload_bytes + 1)  # read at most limit+1 bytes
    return await run_in_threadpool(svc.upload, file.filename, data, auto_backup)


@app.get("/files")
def list_files(limit: int = 50) -> dict:
    return {"files": get_service().catalogue.list_files(max(1, min(limit, 500)))}


@app.get("/files/{file_id}")
def file_details(file_id: str) -> dict:
    return get_service().get_details(file_id)


@app.post("/files/{file_id}/backup", status_code=202, dependencies=ADMIN)
def trigger_backup(file_id: str, slow_seconds: int = 0) -> dict:
    """slow_seconds (demo only): the worker sleeps that long mid-job, so it can be killed (B5)."""
    job, created = get_service().request_backup(file_id, slow_seconds)
    return {"job": job, "created": created}


@app.get("/jobs")
def job_counts() -> dict:
    return {"jobs": get_service().catalogue.job_counts()}


@app.get("/jobs/{job_id}")
def job_status(job_id: int) -> dict:
    job = get_service().catalogue.get_job(job_id)
    if job is None:
        raise AppError(404, "job_not_found", f"No job {job_id}")
    return job


@app.get("/files/{file_id}/verify")
def verify_file(file_id: str) -> dict:
    return get_service().verify(file_id)


@app.delete("/files/{file_id}/original", dependencies=ADMIN)
def delete_original(file_id: str) -> dict:
    return get_service().delete_original(file_id)


@app.post("/files/{file_id}/restore", dependencies=ADMIN)
def restore_file(file_id: str) -> dict:
    return get_service().restore(file_id)


@app.get("/files/{file_id}/content")
def download(file_id: str) -> Response:
    record, data = get_service().read_original(file_id)
    return Response(
        content=data,
        media_type=record["content_type"],
        headers={
            "Content-Disposition": f'attachment; filename="{record["original_name"]}"',
            "X-Catalogue-SHA256": record["sha256"],
        },
    )


@app.get("/files/{file_id}/download/{which}")
def download_copy(file_id: str, which: str) -> Response:
    """original | restored = the live copy; backup = the latest verified backup object."""
    svc = get_service()
    if which in ("original", "restored"):
        record, data = svc.read_original(file_id)
        key = record["original_key"]
    elif which == "backup":
        record = svc._file_or_404(file_id)
        backup = svc.catalogue.latest_verified_backup(file_id)
        if backup is None:
            raise AppError(404, "no_verified_backup", "This file has no verified backup yet.")
        data, key = svc.storage.get_bytes(backup["bucket"], backup["object_key"]), backup["object_key"]
    else:
        raise AppError(400, "bad_copy", "Use original, backup or restored.")
    from .hashing import sha256_bytes
    return Response(content=data, media_type=record["content_type"],
                    headers={"Content-Disposition": f'attachment; filename="{which}-{record["original_name"]}"',
                             "X-Object-Key": key, "X-SHA256": sha256_bytes(data)})


@app.get("/files/{file_id}/events")
def file_events(file_id: str) -> dict:
    svc = get_service()
    svc._file_or_404(file_id)
    return {"events": svc.catalogue.list_events(file_id)}


# ============================================================ final: wallet
class AccountIn(BaseModel):
    owner: str | None = None
    owner_name: str | None = None     # the lab's field name; either one works
    initial_balance: Any = None       # "1000.00" KZT, paid in from the treasury


class TransferIn(BaseModel):
    from_account: str
    to_account: str
    amount: Any            # "25.00" KZT
    description: str = ""


class TopupIn(BaseModel):
    amount: Any


def _account_out(acc: dict) -> dict:
    return {**acc, "balance_kzt": kzt(acc["balance"])}


def _transfer_out(transfer: dict) -> dict:
    return {**transfer, "amount_kzt": kzt(transfer["amount"]),
            "entries": [{**e, "direction": e["side"].upper()} for e in transfer.get("entries", [])]}


def _transfer_response(transfer: dict, replayed: bool) -> JSONResponse:
    """The receipt row was committed in the same transaction (status PENDING);
    a worker generates the file within a few seconds."""
    from fastapi.encoders import jsonable_encoder
    _, receipts = wallet_services()
    receipt = receipts.get_receipt_row(str(transfer["id"]))
    body = {"run_id": load_settings().run_id, "transfer": _transfer_out(transfer), "replayed": replayed,
            "receipt": {"file_id": receipt["file_id"], "state": receipt["state"], "sha256": receipt["sha256"]}}
    return JSONResponse(status_code=200 if replayed else 201, content=jsonable_encoder(body),
                        headers={"Idempotent-Replayed": "true" if replayed else "false"})


@app.post("/accounts", status_code=201, dependencies=ADMIN)
def create_account(body: AccountIn) -> dict:
    wallet, _ = wallet_services()
    initial = 0 if body.initial_balance in (None, "", 0) else parse_money(body.initial_balance, "initial_balance")
    return _account_out(wallet.create_account(body.owner or body.owner_name or "", initial))


@app.get("/accounts")
def list_accounts(limit: int = 200) -> dict:
    wallet, _ = wallet_services()
    return {"run_id": load_settings().run_id,
            "accounts": [_account_out(a) for a in wallet.list_accounts(max(1, min(limit, 1000)))]}


@app.get("/accounts/{account_id}")
def get_account(account_id: str) -> dict:
    wallet, _ = wallet_services()
    return _account_out(wallet.get_account(account_id))


@app.get("/accounts/{account_id}/entries")
def account_entries(account_id: str, limit: int = 100) -> dict:
    wallet, _ = wallet_services()
    return {"entries": wallet.list_entries(account_id, max(1, min(limit, 1000)))}


@app.post("/accounts/{account_id}/topup", dependencies=ADMIN)
def topup(account_id: str, body: TopupIn, idempotency_key: str | None = Header(default=None)) -> JSONResponse:
    wallet, _ = wallet_services()
    transfer, replayed = wallet.topup(idempotency_key, account_id, parse_money(body.amount))
    return _transfer_response(transfer, replayed)


@app.post("/transfers", dependencies=ADMIN)
def create_transfer(body: TransferIn, idempotency_key: str | None = Header(default=None)) -> JSONResponse:
    """Atomic double-entry transfer. Same Idempotency-Key + same body -> same transfer (200, replayed)."""
    wallet, _ = wallet_services()
    transfer, replayed = wallet.transfer(idempotency_key, body.from_account, body.to_account,
                                         parse_money(body.amount), body.description)
    return _transfer_response(transfer, replayed)


@app.get("/ledger/{transfer_id}")
def ledger(transfer_id: str) -> dict:
    wallet, _ = wallet_services()
    t = _transfer_out(wallet.get_transfer(transfer_id))
    return {"transfer_id": transfer_id, "entries": t["entries"], "sum_tiyn": sum(e["amount"] for e in t["entries"])}


@app.get("/transfers/by-key/{idempotency_key}")
def transfer_by_key(idempotency_key: str) -> dict:
    wallet, _ = wallet_services()
    return _transfer_out(wallet.get_transfer_by_key(idempotency_key))


@app.get("/transfers/{transfer_id}")
def get_transfer(transfer_id: str) -> dict:
    wallet, receipts = wallet_services()
    transfer = wallet.get_transfer(transfer_id)
    try:
        receipt = receipts.get_receipt_row(transfer_id)
    except AppError:
        receipt = None
    return {"run_id": load_settings().run_id, "transfer": _transfer_out(transfer), "receipt": receipt}


@app.post("/transfers/{transfer_id}/receipt", dependencies=ADMIN)
def make_receipt(transfer_id: str) -> dict:
    _, receipts = wallet_services()
    return receipts.ensure_receipt(transfer_id)


@app.get("/transfers/{transfer_id}/receipt")
def download_receipt(transfer_id: str) -> Response:
    _, receipts = wallet_services()
    row = receipts.get_receipt_row(transfer_id)
    if row["status"] == "PENDING":
        raise AppError(404, "receipt_pending", "The receipt is not generated yet - try again in a few seconds.")
    record, data = get_service().read_original(row["file_id"])
    return Response(content=data, media_type="application/json",
                    headers={"Content-Disposition": f'attachment; filename="{record["original_name"]}"',
                             "X-Receipt-SHA256": row["sha256"], "X-File-Id": row["file_id"]})


@app.get("/transfers/{transfer_id}/receipt/verify")
def verify_receipt(transfer_id: str) -> dict:
    _, receipts = wallet_services()
    return receipts.verify(transfer_id)


@app.get("/wallet/reconcile")
def reconcile(repair_receipts: bool = False) -> dict:
    """All money invariants on one snapshot. repair_receipts=true creates missing receipts."""
    wallet, receipts = wallet_services()
    repaired = []
    if repair_receipts:  # normally the workers do this; useful when the workers are stopped
        for tid in wallet.pending_receipt_ids() + wallet.transfers_without_receipt_record():
            receipts.ensure_receipt(tid)
            repaired.append(tid)
    report = wallet.reconcile()
    report["receipts"]["generated_now"] = len(repaired)
    report["backup_jobs"] = get_service().catalogue.job_counts()
    return report


@app.get("/wallet/snapshot")
def snapshot() -> dict:
    wallet, _ = wallet_services()
    return wallet.snapshot()


@app.get("/cluster")
def cluster() -> dict:
    wallet, _ = wallet_services()
    return wallet.cluster_info()
