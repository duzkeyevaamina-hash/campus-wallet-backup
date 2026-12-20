"""Business logic: upload -> catalogue -> backup -> loss -> restore.

This module knows nothing about HTTP. The API (main.py) and the worker
(worker.py) both call it, and unit tests call it with a fake storage.
"""
from __future__ import annotations

import re
import uuid
from typing import Any, Protocol

from .catalogue import Catalogue
from .hashing import sha256_bytes
from .storage import ObjectNotFound

# extension -> (content type, magic bytes the file must start with, or None)
ALLOWED_TYPES: dict[str, tuple[str, bytes | None]] = {
    ".pdf": ("application/pdf", b"%PDF-"),
    ".png": ("image/png", b"\x89PNG\r\n\x1a\n"),
    ".jpg": ("image/jpeg", b"\xff\xd8\xff"),
    ".jpeg": ("image/jpeg", b"\xff\xd8\xff"),
    ".txt": ("text/plain", None),
    ".csv": ("text/csv", None),
}

# uploads get random UUID v4 ids; receipts get UUID v5 ids derived from the transfer id (deterministic)
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


class Storage(Protocol):
    def put_bytes(self, bucket: str, key: str, data: bytes, content_type: str, metadata: dict[str, str]) -> None: ...
    def get_bytes(self, bucket: str, key: str) -> bytes: ...
    def exists(self, bucket: str, key: str) -> bool: ...
    def delete(self, bucket: str, key: str) -> None: ...


class AppError(Exception):
    """An error with an HTTP status, so 'invalid requests fail clearly'."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def safe_filename(name: str | None) -> str:
    """Keep only the base name and safe characters (no '../', no spaces, no unicode tricks)."""
    if not name:
        raise AppError(400, "missing_filename", "The uploaded file has no file name.")
    base = name.replace("\\", "/").rsplit("/", 1)[-1]
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", base).strip("._")
    if not cleaned:
        raise AppError(400, "bad_filename", "The file name is empty after removing unsafe characters.")
    return cleaned[-100:]


class BackupService:
    def __init__(self, storage: Storage, catalogue: Catalogue, originals_bucket: str, backup_bucket: str,
                 max_upload_bytes: int, auto_backup: bool = True, run_id: str = "local"):
        self.storage = storage
        self.catalogue = catalogue
        self.originals_bucket = originals_bucket
        self.backup_bucket = backup_bucket
        self.max_upload_bytes = max_upload_bytes
        self.auto_backup = auto_backup
        self.run_id = run_id

    # ------------------------------------------------------------------ helpers
    def _file_or_404(self, file_id: str) -> dict[str, Any]:
        if not _UUID_RE.match(file_id or ""):
            raise AppError(400, "invalid_file_id", "file_id must be a UUID.")
        record = self.catalogue.get_file(file_id)
        if record is None:
            raise AppError(404, "file_not_found", f"No file with id {file_id} in the catalogue.")
        return record

    def backup_key(self, file_id: str, sha256: str) -> str:
        return f"backups/{self.run_id}/{file_id}/{sha256}"

    def _read_hash(self, bucket: str, key: str) -> tuple[bytes | None, str | None]:
        try:
            data = self.storage.get_bytes(bucket, key)
        except ObjectNotFound:
            return None, None
        return data, sha256_bytes(data)

    # ------------------------------------------------------------------ A3: upload
    def upload(self, filename: str | None, data: bytes, auto_backup: bool | None = None) -> dict[str, Any]:
        name = safe_filename(filename)
        if len(data) == 0:
            raise AppError(400, "empty_file", "The uploaded file is empty (0 bytes).")
        if len(data) > self.max_upload_bytes:
            raise AppError(413, "file_too_large", f"File is larger than {self.max_upload_bytes} bytes.")
        ext = "." + name.rsplit(".", 1)[-1].lower() if "." in name else ""
        if ext not in ALLOWED_TYPES:
            allowed = ", ".join(sorted(ALLOWED_TYPES))
            raise AppError(415, "unsupported_type", f"Extension '{ext or '(none)'}' is not allowed. Allowed: {allowed}.")
        content_type, magic = ALLOWED_TYPES[ext]
        if magic is not None and not data.startswith(magic):
            raise AppError(415, "content_mismatch", f"File content does not look like a real {ext} file.")

        file_id = str(uuid.uuid4())
        return self._store(file_id, name, data, content_type, self.auto_backup if auto_backup is None else auto_backup)

    def _store(self, file_id: str, name: str, data: bytes, content_type: str, auto_backup: bool) -> dict[str, Any]:
        digest = sha256_bytes(data)
        key = f"originals/{self.run_id}/{file_id}/{name}"

        # 1) store the original bytes in MinIO, 2) only then write the catalogue row.
        self.storage.put_bytes(self.originals_bucket, key, data, content_type, {"sha256": digest, "file-id": file_id, "run-id": self.run_id})
        created = self.catalogue.insert_file_if_absent({
            "id": file_id, "run_id": self.run_id, "original_name": name, "content_type": content_type, "size_bytes": len(data),
            "sha256": digest, "original_bucket": self.originals_bucket, "original_key": key, "status": "uploaded",
        })
        if created:
            self.catalogue.add_event(file_id, "uploaded", sha256=digest, size=len(data), key=key)

        job = None
        if auto_backup:
            job, job_created = self.catalogue.enqueue_job(file_id)
            if job_created:
                self.catalogue.add_event(file_id, "backup_job_enqueued", job_id=job["id"])
        return {"file": self.catalogue.get_file(file_id), "backup_job": job, "created": created}

    def store_generated(self, file_id: str, name: str, data: bytes, content_type: str = "text/plain") -> dict[str, Any]:
        """Store a file the system generated itself (a receipt) under a FIXED id.

        Idempotent: calling it again with the same id and the same bytes changes nothing.
        If the catalogue already has this id, the original is NOT overwritten - a missing or
        corrupted original must go through restore(), which checks hashes."""
        digest = sha256_bytes(data)
        existing = self.catalogue.get_file(file_id)
        if existing is not None:
            if existing["sha256"] != digest:
                raise AppError(409, "generated_file_mismatch",
                               f"File {file_id} exists with a different SHA-256; generation is not deterministic.")
            return {"file": existing, "backup_job": None, "created": False}
        return self._store(file_id, safe_filename(name), data, content_type, self.auto_backup)

    def get_details(self, file_id: str) -> dict[str, Any]:
        record = self._file_or_404(file_id)
        return {
            "file": record,
            "original_present": self.storage.exists(record["original_bucket"], record["original_key"]),
            "backups": self.catalogue.list_backups(file_id),
            "jobs": self.catalogue.list_jobs(file_id),
        }

    # ------------------------------------------------------------------ A3: backup
    def request_backup(self, file_id: str, slow_seconds: int = 0) -> tuple[dict[str, Any], bool]:
        record = self._file_or_404(file_id)
        if not self.storage.exists(record["original_bucket"], record["original_key"]):
            raise AppError(409, "original_missing", "The original is missing - restore it before taking a new backup.")
        if not 0 <= slow_seconds <= 120:
            raise AppError(400, "bad_slow_seconds", "slow_seconds must be between 0 and 120.")
        job, created = self.catalogue.enqueue_job(file_id, slow_seconds)
        if created:
            self.catalogue.add_event(file_id, "backup_job_enqueued", job_id=job["id"], slow_seconds=slow_seconds)
        return job, created

    def run_backup(self, file_id: str) -> dict[str, Any]:
        """Executed by the worker. Steps:
        1. read the original from MinIO and hash it; it must match the catalogue hash
        2. write the backup object (key contains the hash)
        3. read the backup back and hash it again
        4. mark the backup verified only if original hash == backup hash == catalogue hash
        """
        record = self.catalogue.get_file(file_id)
        if record is None:
            raise AppError(404, "file_not_found", f"No file {file_id}")
        expected = record["sha256"]

        data, original_hash = self._read_hash(record["original_bucket"], record["original_key"])
        if data is None:
            raise AppError(409, "original_missing", "Original object is missing; cannot back it up.")
        if original_hash != expected:
            self.catalogue.add_event(file_id, "backup_failed_original_corrupted", expected=expected, actual=original_hash)
            raise AppError(409, "original_corrupted",
                           f"Original hash {original_hash} != catalogue hash {expected}; refusing to back up bad data.")

        key = self.backup_key(file_id, expected)
        self.storage.put_bytes(self.backup_bucket, key, data, record["content_type"],
                               {"sha256": expected, "file-id": file_id})

        _, backup_hash = self._read_hash(self.backup_bucket, key)
        verified = backup_hash == original_hash == expected
        backup_id = self.catalogue.insert_backup(file_id, self.backup_bucket, key, backup_hash or "", len(data), verified)
        result = {"backup_id": backup_id, "bucket": self.backup_bucket, "key": key,
                  "catalogue_sha256": expected, "original_sha256": original_hash,
                  "backup_sha256": backup_hash, "verified": verified}
        if not verified:
            self.catalogue.add_event(file_id, "backup_verification_failed", **result)
            raise AppError(500, "backup_not_verified", "Backup copy hash does not match the original.")
        if record["status"] == "uploaded":
            self.catalogue.set_file_status(file_id, "backed_up")
        self.catalogue.add_event(file_id, "backup_verified", **result)
        return result

    # ------------------------------------------------------------------ verify
    def verify(self, file_id: str) -> dict[str, Any]:
        """Re-hash the original and the latest verified backup right now."""
        record = self._file_or_404(file_id)
        _, original_hash = self._read_hash(record["original_bucket"], record["original_key"])
        backup = self.catalogue.latest_verified_backup(file_id)
        backup_hash = None
        if backup:
            _, backup_hash = self._read_hash(backup["bucket"], backup["object_key"])
        expected = record["sha256"]
        return {
            "file_id": file_id,
            "catalogue_sha256": expected,
            "original_sha256": original_hash,
            "original_present": original_hash is not None,
            "original_ok": original_hash == expected,
            "backup_key": backup["object_key"] if backup else None,
            "backup_sha256": backup_hash,
            "backup_ok": backup_hash == expected,
        }

    # ------------------------------------------------------------------ A4: loss
    def delete_original(self, file_id: str) -> dict[str, Any]:
        """Simulate losing the original - but only when it is SAFE:
        a verified backup must exist and must still hash correctly right now."""
        record = self._file_or_404(file_id)
        if not self.storage.exists(record["original_bucket"], record["original_key"]):
            raise AppError(409, "original_already_missing", "The original is already missing.")
        backup = self.catalogue.latest_verified_backup(file_id)
        if backup is None:
            raise AppError(409, "no_verified_backup", "Refusing to delete: this file has no verified backup yet.")
        _, backup_hash = self._read_hash(backup["bucket"], backup["object_key"])
        if backup_hash != record["sha256"]:
            raise AppError(409, "backup_not_healthy",
                           "Refusing to delete: the backup is missing or its hash no longer matches.")

        self.storage.delete(record["original_bucket"], record["original_key"])
        self.catalogue.set_file_status(file_id, "original_lost")
        detail = {"deleted_key": record["original_key"], "backup_key": backup["object_key"],
                  "backup_sha256": backup_hash}
        self.catalogue.add_event(file_id, "original_deleted", **detail)
        return {"file_id": file_id, "status": "original_lost", **detail}

    # ------------------------------------------------------------------ A4: restore
    def restore(self, file_id: str) -> dict[str, Any]:
        record = self._file_or_404(file_id)
        expected = record["sha256"]
        _, current_hash = self._read_hash(record["original_bucket"], record["original_key"])
        if current_hash == expected:
            raise AppError(409, "original_intact", "The original is present and intact - nothing to restore.")

        backup = self.catalogue.latest_verified_backup(file_id)
        if backup is None:
            raise AppError(409, "no_verified_backup", "No verified backup exists for this file.")
        data, backup_hash = self._read_hash(backup["bucket"], backup["object_key"])
        if data is None or backup_hash != expected:
            raise AppError(409, "backup_not_healthy", "The backup is missing or corrupted - cannot restore.")

        self.storage.put_bytes(record["original_bucket"], record["original_key"], data, record["content_type"],
                               {"sha256": expected, "file-id": file_id, "restored-from": backup["object_key"]})
        _, restored_hash = self._read_hash(record["original_bucket"], record["original_key"])
        identical = restored_hash == expected
        result = {"file_id": file_id, "catalogue_sha256": expected, "backup_sha256": backup_hash,
                  "restored_sha256": restored_hash, "byte_identical": identical,
                  "restored_key": record["original_key"], "from_backup_key": backup["object_key"],
                  "previous_state": "missing" if current_hash is None else "corrupted"}
        if not identical:
            self.catalogue.add_event(file_id, "restore_failed", **result)
            raise AppError(500, "restore_not_identical", "Restored object hash does not match the catalogue.")
        self.catalogue.set_file_status(file_id, "restored")
        self.catalogue.add_event(file_id, "restored", **result)
        return result

    # ------------------------------------------------------------------ download
    def read_original(self, file_id: str) -> tuple[dict[str, Any], bytes]:
        record = self._file_or_404(file_id)
        try:
            data = self.storage.get_bytes(record["original_bucket"], record["original_key"])
        except ObjectNotFound:
            raise AppError(404, "original_missing", "The original object is missing. Restore it from backup.")
        return record, data
