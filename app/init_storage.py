"""One-shot MinIO setup, run by the `storage-init` container before the API starts.

1. wait until MinIO answers
2. create the two buckets (idempotent)
3. enable versioning on the backup bucket (an overwrite never destroys old backup bytes)
4. remove any bucket policy -> buckets are private (no anonymous access)
5. prove it: an anonymous (unsigned) request must get 403 Access Denied

Run manually:  python -m app.init_storage
"""
from __future__ import annotations

import sys
import time

import requests
from botocore.exceptions import ClientError

from .config import load_settings
from .storage import S3Storage


def wait_for_minio(client, timeout: int = 90) -> None:
    deadline = time.time() + timeout
    while True:
        try:
            client.list_buckets()
            print("[init] MinIO is up")
            return
        except Exception as exc:
            if time.time() > deadline:
                raise SystemExit(f"[init] MinIO not reachable after {timeout}s: {exc}")
            print("[init] waiting for MinIO ...")
            time.sleep(2)


def ensure_bucket(client, name: str) -> None:
    try:
        client.head_bucket(Bucket=name)
        print(f"[init] bucket {name} already exists")
    except ClientError:
        client.create_bucket(Bucket=name)
        print(f"[init] bucket {name} created")


def make_private(client, name: str) -> None:
    try:
        client.delete_bucket_policy(Bucket=name)
    except ClientError:
        pass  # no policy at all is already private
    print(f"[init] bucket {name}: no public policy")


def main() -> int:
    s = load_settings()
    client = S3Storage(s.minio_endpoint, s.s3_access_key, s.s3_secret_key, s.s3_region).client
    wait_for_minio(client)
    for bucket in (s.originals_bucket, s.backup_bucket):
        ensure_bucket(client, bucket)
        make_private(client, bucket)
    client.put_bucket_versioning(Bucket=s.backup_bucket, VersioningConfiguration={"Status": "Enabled"})
    print(f"[init] versioning enabled on {s.backup_bucket}")

    ok = True
    for bucket in (s.originals_bucket, s.backup_bucket):
        status = requests.get(f"{s.minio_endpoint}/{bucket}/", timeout=5).status_code
        print(f"[init] anonymous GET {bucket} -> HTTP {status}")
        ok = ok and status == 403
    if not ok:
        print("[init] ERROR: a bucket is publicly readable")
        return 1
    print("[init] done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
