"""File integration test against the REAL running stack (API + worker + MinIO).

Start the stack first, then run inside the api container:
    docker compose exec api pytest -m integration -v
"""
import os
import secrets
import time

import pytest
import requests

from app.hashing import sha256_bytes

API = os.getenv("API_URL", "http://localhost:8000")
AUTH = {"X-Admin-Token": os.getenv("ADMIN_TOKEN", "")}
MINIO = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def stack_is_up():
    try:
        requests.get(f"{API}/health", timeout=3).raise_for_status()
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"API not reachable at {API}: {exc}. Start it with: docker compose up -d --build")


def wait_for_verified_backup(file_id: str, timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        details = requests.get(f"{API}/files/{file_id}", timeout=5).json()
        if any(b["verified"] for b in details["backups"]):
            return details
        time.sleep(0.5)
    pytest.fail(f"no verified backup after {timeout}s: {details}")


def test_upload_backup_loss_restore_byte_identical():
    content = f"Campus Wallet receipt\nid={secrets.token_hex(8)}\ntotal=1990 KZT\n".encode()
    expected = sha256_bytes(content)

    # 1. upload
    r = requests.post(headers=AUTH, url=f"{API}/files", files={"file": ("receipt.txt", content, "text/plain")}, timeout=10)
    assert r.status_code == 201, r.text
    file = r.json()["file"]
    file_id = file["id"]
    assert file["sha256"] == expected and file["size_bytes"] == len(content)

    # 2. object is in MinIO but NOT publicly readable (anonymous GET is denied)
    anon = requests.get(f"{MINIO}/{file['original_bucket']}/{file['original_key']}", timeout=5)
    assert anon.status_code == 403

    # 3. trigger backup (idempotent) and wait for the worker to verify it
    assert requests.post(headers=AUTH, url=f"{API}/files/{file_id}/backup", timeout=5).status_code == 202
    details = wait_for_verified_backup(file_id)
    backup = next(b for b in details["backups"] if b["verified"])
    assert backup["sha256"] == expected
    assert details["file"]["status"] == "backed_up"

    # 4. simulate loss of the original
    r = requests.delete(headers=AUTH, url=f"{API}/files/{file_id}/original", timeout=5)
    assert r.status_code == 200, r.text
    assert requests.get(f"{API}/files/{file_id}/content", timeout=5).status_code == 404

    # 5. restore and prove byte-identical
    r = requests.post(headers=AUTH, url=f"{API}/files/{file_id}/restore", timeout=10)
    assert r.status_code == 200, r.text
    result = r.json()
    assert result["byte_identical"] is True
    assert result["restored_sha256"] == result["backup_sha256"] == expected

    downloaded = requests.get(f"{API}/files/{file_id}/content", timeout=5).content
    assert downloaded == content
    assert sha256_bytes(downloaded) == expected


@pytest.mark.parametrize("files,status", [
    ({"file": ("empty.txt", b"", "text/plain")}, 400),
    ({"file": ("virus.exe", b"MZ", "application/octet-stream")}, 415),
    ({"file": ("fake.pdf", b"hello", "application/pdf")}, 415),
    ({"wrong_field": ("a.txt", b"hi", "text/plain")}, 422),
])
def test_invalid_uploads_fail_clearly(files, status):
    r = requests.post(headers=AUTH, url=f"{API}/files", files=files, timeout=5)
    assert r.status_code == status, r.text


def test_unknown_file_returns_404():
    r = requests.get(f"{API}/files/123e4567-e89b-42d3-a456-426614174000", timeout=5)
    assert r.status_code == 404 and r.json()["error"] == "file_not_found"
