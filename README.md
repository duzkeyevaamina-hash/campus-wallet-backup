# Campus Wallet — Receipt Backup & Recovery (endterm)

A file backup/recovery subsystem for the Campus Wallet project. It stores original
files (receipts) in **MinIO** (S3-compatible storage on my own machine), keeps a
**file catalogue** with SHA-256 checksums, backs files up with a **background worker**
that verifies hashes, survives the loss of an original and **restores it byte-identical**.

Everything runs locally with Docker Compose — no cloud accounts.

## Architecture

```
            HTTP (localhost:8000)
 client ───────────────────────────► api (FastAPI)
  curl / Swagger / demo.py             │  1. validate + SHA-256
                                       │  2. PUT original ─────────────► MinIO  campus-originals
                                       │  3. INSERT files row + job ─┐         originals/<id>/<name>
                                       ▼                             │
                         SQLite catalogue (/data/catalogue.db)       │
                         files · backups · backup_jobs · events      │
                                       ▲                             │
                                       │  claim job (atomic UPDATE…RETURNING)
                                  worker (python -m app.worker)      │
                                       │  read original → hash → PUT backup → read back → hash
                                       └─────────────────────────────► MinIO  campus-backups
                                                                              backups/<id>/<sha256>
```

| Container | Role |
|---|---|
| `minio` | object storage, ports bound to `127.0.0.1` only |
| `storage-init` | one-shot: waits for MinIO, creates private buckets, enables versioning on backups |
| `api` | REST API + Swagger UI at http://localhost:8000/docs |
| `worker` | polls the job queue, makes and verifies backups |

### Code map

| File | What it does |
|---|---|
| `app/main.py` | HTTP routes only (thin layer) |
| `app/service.py` | all business logic: upload, backup, verify, delete, restore |
| `app/catalogue.py` | SQLite schema + queries (files, backups, jobs, events) |
| `app/storage.py` | boto3 wrapper for MinIO |
| `app/hashing.py` | SHA-256 helpers |
| `app/worker.py` | background worker loop |
| `app/init_storage.py` | bucket setup + "not public" check |
| `scripts/demo.py` | step-by-step live demo |
| `tests/` | unit tests (no Docker) + file integration test (real stack) |

## A1. Prepare MinIO and local configuration

Requirements: Docker Desktop (or Docker Engine + Compose v2), Git.

```bash
git clone <this repo> && cd campus-wallet-backup
cp .env.example .env          # Windows PowerShell: copy .env.example .env
# edit .env and set your own MINIO_ROOT_PASSWORD (8+ characters)
```

> MinIO removed its own images from Docker Hub and Quay in 2026, so the default image is
> Chainguard's free build `cgr.dev/chainguard/minio:latest`. If the lab uses another image,
> set `MINIO_IMAGE=...` in `.env`.

## A2. Start the single-node system

```bash
docker compose up -d --build
docker compose ps                         # minio, api, worker = running; storage-init = exited (0)
docker compose logs storage-init          # buckets created, anonymous GET -> HTTP 403
curl http://localhost:8000/health
```

MinIO console: http://localhost:9001 (login with the values from `.env`).

## A3. Upload a file and verify its backup

```bash
curl -F "file=@scripts/sample_receipt.txt" http://localhost:8000/files
# copy "id" from the answer
curl http://localhost:8000/files/<id>                 # catalogue entry: size, sha256, original_key
curl -X POST http://localhost:8000/files/<id>/backup  # trigger the worker (no duplicate jobs)
docker compose logs -f worker                         # "claimed job ... DONE ... verified=True"
curl http://localhost:8000/files/<id>/verify          # original vs backup hashes right now
```

On Windows PowerShell use `curl.exe` instead of `curl`.

## A4. Simulate loss of the original and restore it

```bash
curl -X DELETE http://localhost:8000/files/<id>/original   # refused (409) unless a verified backup exists
curl -i http://localhost:8000/files/<id>/content            # 404 original_missing
curl -X POST http://localhost:8000/files/<id>/restore       # restored_sha256 == catalogue_sha256
curl -o restored.txt http://localhost:8000/files/<id>/content
```

Prove the bytes are identical:

| OS | Command |
|---|---|
| macOS | `shasum -a 256 scripts/sample_receipt.txt restored.txt` |
| Linux / Git Bash | `sha256sum scripts/sample_receipt.txt restored.txt` |
| Windows | `Get-FileHash scripts\sample_receipt.txt, restored.txt -Algorithm SHA256` |

Or run the whole defense flow in one go (same on every OS):

```bash
docker compose exec api python scripts/demo.py              # press Enter between steps
docker compose exec api python scripts/demo.py --no-pause
```

## A5. Endterm tests

```bash
docker compose exec api pytest -v                    # all 29 tests (unit + integration)
docker compose exec api pytest -m integration -v     # only the file integration test (real MinIO)
pytest -m "not integration" -v                       # unit tests on the host, no Docker
```

The integration test uploads a file, checks that an **anonymous request to MinIO gets 403**,
waits for the verified backup, deletes the original, restores it and compares bytes and SHA-256.
It also checks that invalid requests fail clearly (empty file 400, wrong type 415,
fake PDF 415, missing field 422, unknown id 404).

## API

| Method | Path | Meaning |
|---|---|---|
| GET | `/health` | API + buckets reachable |
| POST | `/files` | upload (multipart field `file`) → 201 |
| GET | `/files` | list catalogue |
| GET | `/files/{id}` | catalogue entry + backups + jobs |
| POST | `/files/{id}/backup` | enqueue backup job → 202 |
| GET | `/jobs/{job_id}` | job status |
| GET | `/files/{id}/verify` | re-hash original and backup now |
| DELETE | `/files/{id}/original` | simulate loss (only with a healthy verified backup) |
| POST | `/files/{id}/restore` | restore from the latest verified backup |
| GET | `/files/{id}/content` | download the original |
| GET | `/files/{id}/events` | audit log |

Errors always look like `{"error": "<code>", "detail": "<human message>"}`.

## Security

* No secrets in Git: `.env` is in `.gitignore`; only `.env.example` with placeholders is committed.
* MinIO ports are bound to `127.0.0.1`; buckets have no public policy; `storage-init` and the
  integration test both prove anonymous access returns **403**.
* Upload checks: size limit, extension allow-list, magic bytes for PDF/PNG/JPEG,
  file-name sanitising (no `../`), UUID ids.
* The app container runs as a non-root user.
* An original can only be deleted when a verified backup exists **and** re-hashes correctly right now.

## Known limitations

* Single node: one MinIO disk, one API, one worker — a disk failure loses both buckets.
  Real backups should go to a second machine or site (e.g. MinIO bucket replication).
* SQLite catalogue is fine for one node, but would become Postgres for several API instances.
* The app uses the MinIO root credentials; production would use a separate least-privilege user
  that cannot delete backups.
* Files are read into memory (max 10 MiB), which is fine for receipts but not for large media.
* No authentication on the API — it is only reachable from localhost.

## Git workflow

Commit as you go through A1–A5 (sustained history, not one dump), then tag:

```bash
git tag -a endterm -m "Endterm pre-defense: file backup and recovery"
git push origin main --tags
```

## AI assistance

Parts of the code and documentation were drafted with the help of an AI assistant (Claude).
I reviewed, ran and tested everything and can explain and modify every part.

## Sources

* MinIO / S3 API — https://min.io/docs/minio/linux/developers/python/API.html
* boto3 S3 client — https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html
* FastAPI — https://fastapi.tiangolo.com
* SQLite `UPDATE … RETURNING` — https://www.sqlite.org/lang_returning.html
* Chainguard MinIO image — https://images.chainguard.dev/directory/image/minio/overview
