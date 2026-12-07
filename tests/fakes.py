"""In-memory stand-in for MinIO, used by the unit tests (no Docker needed)."""
from __future__ import annotations

from app.storage import ObjectNotFound


class FakeStorage:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.metadata: dict[tuple[str, str], dict[str, str]] = {}
        self.corrupt_backup_writes = False  # simulate a broken disk on the backup side

    def put_bytes(self, bucket, key, data, content_type, metadata):
        if self.corrupt_backup_writes and key.startswith("backups/"):
            data = data[:-1] + bytes([data[-1] ^ 0xFF])
        self.objects[(bucket, key)] = bytes(data)
        self.metadata[(bucket, key)] = dict(metadata)

    def get_bytes(self, bucket, key):
        try:
            return self.objects[(bucket, key)]
        except KeyError:
            raise ObjectNotFound(f"{bucket}/{key}")

    def exists(self, bucket, key):
        return (bucket, key) in self.objects

    def delete(self, bucket, key):
        self.objects.pop((bucket, key), None)

    def ping(self, bucket):
        return True
