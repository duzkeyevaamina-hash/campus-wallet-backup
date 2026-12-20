"""Unit tests for the backup/restore logic with an in-memory MinIO and a temp SQLite file.
Run anywhere:  pytest tests/test_service.py -v
"""
import pytest

from app.hashing import sha256_bytes
from app.service import AppError
from app.worker import process_one

PDF = b"%PDF-1.4\n% Campus Wallet receipt #42\nTotal: 2500 KZT\n%%EOF\n"


def upload(service, name="receipt.pdf", data=PDF):
    return service.upload(name, data)["file"]


# ---------------- upload + catalogue ----------------
def test_upload_stores_original_and_catalogue_row(service, storage):
    rec = upload(service)
    assert rec["sha256"] == sha256_bytes(PDF)
    assert rec["size_bytes"] == len(PDF)
    assert rec["status"] == "uploaded" and rec["run_id"] == "local"
    assert rec["original_key"] == f"originals/local/{rec['id']}/receipt.pdf"
    assert storage.get_bytes("campus-originals", rec["original_key"]) == PDF


def test_upload_enqueues_one_backup_job(service, catalogue):
    rec = upload(service)
    jobs = catalogue.list_jobs(rec["id"])
    assert len(jobs) == 1 and jobs[0]["status"] == "pending"
    job, created = service.request_backup(rec["id"])  # second trigger does not duplicate
    assert created is False and job["id"] == jobs[0]["id"]


@pytest.mark.parametrize("name,data,status,code", [
    ("receipt.pdf", b"", 400, "empty_file"),
    ("receipt.exe", b"MZ....", 415, "unsupported_type"),
    ("receipt.pdf", b"not really a pdf", 415, "content_mismatch"),
    ("", b"hello", 400, "missing_filename"),
    ("big.txt", b"x" * (1024 * 1024 + 1), 413, "file_too_large"),
], ids=["empty", "exe", "fake-pdf", "no-name", "too-large"])
def test_invalid_uploads_fail_clearly(service, name, data, status, code):
    with pytest.raises(AppError) as err:
        service.upload(name, data)
    assert (err.value.status, err.value.code) == (status, code)


def test_path_traversal_name_is_sanitised(service):
    rec = upload(service, name="../../etc/receipt.txt", data=b"hello")
    assert rec["original_name"] == "receipt.txt"
    assert ".." not in rec["original_key"]


def test_unknown_and_invalid_ids(service):
    with pytest.raises(AppError) as e1:
        service.get_details("not-a-uuid")
    assert e1.value.status == 400
    with pytest.raises(AppError) as e2:
        service.get_details("123e4567-e89b-42d3-a456-426614174000")
    assert e2.value.status == 404


# ---------------- backup worker ----------------
def test_worker_claims_job_creates_and_verifies_backup(service, catalogue, storage):
    rec = upload(service)
    assert process_one(service, "w1", lease_seconds=60, max_attempts=3) is True
    job = catalogue.list_jobs(rec["id"])[0]
    assert job["status"] == "done" and job["claimed_by"] == "w1" and job["attempts"] == 1
    backup = catalogue.latest_verified_backup(rec["id"])
    assert backup["object_key"] == f"backups/local/{rec['id']}/{rec['sha256']}"
    assert backup["sha256"] == rec["sha256"]
    assert storage.get_bytes("campus-backups", backup["object_key"]) == PDF
    assert catalogue.get_file(rec["id"])["status"] == "backed_up"
    assert process_one(service, "w1", 60, 3) is False  # queue now empty


def test_job_cannot_be_claimed_twice(service, catalogue):
    upload(service)
    first = catalogue.claim_next_job("w1", lease_seconds=60)
    second = catalogue.claim_next_job("w2", lease_seconds=60)
    assert first is not None and second is None


def test_stale_job_is_reclaimed(service, catalogue):
    upload(service)
    catalogue.claim_next_job("crashed-worker", lease_seconds=60)
    again = catalogue.claim_next_job("w2", lease_seconds=-1)  # lease already expired
    assert again is not None and again["claimed_by"] == "w2" and again["attempts"] == 2


def test_backup_fails_if_backup_copy_is_corrupted(service, catalogue, storage):
    rec = upload(service)
    storage.corrupt_backup_writes = True
    process_one(service, "w1", 60, 3)
    assert catalogue.list_jobs(rec["id"])[0]["status"] == "failed"
    assert catalogue.latest_verified_backup(rec["id"]) is None


def test_backup_refuses_corrupted_original(service, catalogue, storage):
    rec = upload(service)
    storage.objects[("campus-originals", rec["original_key"])] = b"%PDF-tampered"
    process_one(service, "w1", 60, 3)
    job = catalogue.list_jobs(rec["id"])[0]
    assert job["status"] == "failed" and "catalogue hash" in job["error"]


# ---------------- loss + restore ----------------
def test_cannot_delete_original_without_verified_backup(service):
    rec = upload(service)
    with pytest.raises(AppError) as err:
        service.delete_original(rec["id"])
    assert err.value.code == "no_verified_backup"


def test_full_flow_delete_and_restore_is_byte_identical(service, storage):
    rec = upload(service)
    process_one(service, "w1", 60, 3)

    deleted = service.delete_original(rec["id"])
    assert deleted["status"] == "original_lost"
    assert not storage.exists("campus-originals", rec["original_key"])
    with pytest.raises(AppError) as err:
        service.read_original(rec["id"])
    assert err.value.status == 404

    result = service.restore(rec["id"])
    assert result["byte_identical"] is True
    assert result["catalogue_sha256"] == result["backup_sha256"] == result["restored_sha256"] == sha256_bytes(PDF)
    _, data = service.read_original(rec["id"])
    assert data == PDF  # exact same bytes
    assert service.verify(rec["id"])["original_ok"] is True


def test_restore_repairs_corrupted_original(service, storage):
    rec = upload(service)
    process_one(service, "w1", 60, 3)
    storage.objects[("campus-originals", rec["original_key"])] = b"%PDF-garbage"
    assert service.verify(rec["id"])["original_ok"] is False
    result = service.restore(rec["id"])
    assert result["previous_state"] == "corrupted" and result["byte_identical"] is True


def test_restore_refused_when_original_intact(service):
    rec = upload(service)
    process_one(service, "w1", 60, 3)
    with pytest.raises(AppError) as err:
        service.restore(rec["id"])
    assert err.value.code == "original_intact"


def test_delete_refused_when_backup_object_lost(service, storage, catalogue):
    rec = upload(service)
    process_one(service, "w1", 60, 3)
    backup = catalogue.latest_verified_backup(rec["id"])
    storage.delete("campus-backups", backup["object_key"])
    with pytest.raises(AppError) as err:
        service.delete_original(rec["id"])
    assert err.value.code == "backup_not_healthy"
    assert storage.exists("campus-originals", rec["original_key"])  # original kept safe


def test_events_audit_log(service, catalogue):
    rec = upload(service)
    process_one(service, "w1", 60, 3)
    service.delete_original(rec["id"])
    service.restore(rec["id"])
    names = [e["event"] for e in catalogue.list_events(rec["id"])]
    assert names == ["uploaded", "backup_job_enqueued", "backup_job_claimed", "backup_verified",
                     "original_deleted", "restored"]
