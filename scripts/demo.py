"""Live defense demo: upload -> catalogue -> backup -> loss -> restore -> identical bytes.

Run inside the api container (works the same on Windows / macOS / Linux):
    docker compose exec api python scripts/demo.py           # step by step, press Enter
    docker compose exec api python scripts/demo.py --no-pause
    docker compose exec api python scripts/demo.py --file scripts/sample_receipt.txt
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.hashing import sha256_bytes  # noqa: E402

API = os.getenv("API_URL", "http://127.0.0.1:8000")
AUTH = {"X-Admin-Token": os.getenv("ADMIN_TOKEN", "")}
GREEN, RED, BOLD, END = "\033[92m", "\033[91m", "\033[1m", "\033[0m"


def step(title: str, pause: bool) -> None:
    if pause:
        input(f"\n{BOLD}--> next: {title}  [Enter]{END}")
    else:
        print(f"\n{BOLD}--> {title}{END}")


def show(obj) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", help="file to upload (default: a generated receipt)")
    parser.add_argument("--no-pause", action="store_true")
    args = parser.parse_args()
    pause = not args.no_pause

    if args.file:
        name = os.path.basename(args.file)
        with open(args.file, "rb") as fh:
            content = fh.read()
    else:
        name = f"receipt-{datetime.now():%Y%m%d-%H%M%S}.txt"
        content = (f"CAMPUS WALLET RECEIPT\nDate: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
                   f"Item: Canteen lunch\nAmount: 1990 KZT\n").encode()
    local_hash = sha256_bytes(content)

    step("0. health check", pause)
    show(requests.get(f"{API}/health", timeout=5).json())

    step(f"1. upload {name} ({len(content)} bytes)", pause)
    print(f"local SHA-256 before upload: {local_hash}")
    r = requests.post(headers=AUTH, url=f"{API}/files", files={"file": (name, content)}, timeout=15)
    print("HTTP", r.status_code)
    show(r.json())
    r.raise_for_status()
    file_id = r.json()["file"]["id"]

    step("2. catalogue entry (metadata, size, SHA-256, S3 key)", pause)
    show(requests.get(f"{API}/files/{file_id}", timeout=5).json()["file"])

    step("3. trigger backup worker and wait for verification", pause)
    show(requests.post(headers=AUTH, url=f"{API}/files/{file_id}/backup", timeout=5).json())
    for _ in range(60):
        details = requests.get(f"{API}/files/{file_id}", timeout=5).json()
        if any(b["verified"] for b in details["backups"]):
            break
        time.sleep(0.5)
    print("jobs:")
    show(details["jobs"])
    print("backups:")
    show(details["backups"])
    show(requests.get(f"{API}/files/{file_id}/verify", timeout=10).json())

    step("4. simulate loss: delete the original (only allowed with a verified backup)", pause)
    show(requests.delete(headers=AUTH, url=f"{API}/files/{file_id}/original", timeout=10).json())
    r = requests.get(f"{API}/files/{file_id}/content", timeout=5)
    print(f"download after loss -> HTTP {r.status_code} {r.json()}")

    step("5. restore from the verified backup", pause)
    restored = requests.post(headers=AUTH, url=f"{API}/files/{file_id}/restore", timeout=15).json()
    show(restored)

    step("6. download and prove byte-identical", pause)
    data = requests.get(f"{API}/files/{file_id}/content", timeout=10).content
    restored_hash = sha256_bytes(data)
    print(f"original (local) : {local_hash}")
    print(f"restored (download): {restored_hash}")
    identical = restored_hash == local_hash and data == content
    print((GREEN + "BYTE-IDENTICAL: hashes match" if identical else RED + "MISMATCH") + END)

    step("7. audit log", pause)
    for e in requests.get(f"{API}/files/{file_id}/events", timeout=5).json()["events"]:
        print(f"{e['created_at']}  {e['event']}")
    return 0 if identical else 1


if __name__ == "__main__":
    sys.exit(main())
