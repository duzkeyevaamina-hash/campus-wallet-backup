# Campus Wallet: wallet, receipts and distributed recovery (final project)

Campus Wallet is a small payment system that runs locally with Docker Compose:

* **Wallet:** accounts, an atomic **double-entry ledger** and **idempotent transfers** that stay safe under concurrency
* **Receipts:** the transfer transaction itself writes a **pending receipt** (outbox); a worker then generates a **deterministic JSON receipt** with my RUN_ID, which is stored, backed up and restorable through my endterm subsystem
* **Database:** a **3-node YugabyteDB cluster** (yb1, yb2, yb3; Raft, replication factor 3) with failure experiments
* **Workers:** **two backup workers** with lease-based crash recovery and fenced completion
* **Deployment:** local deployment with persistent volumes, load tests at three levels, reconciliation, and an evidence folder with a run manifest

It follows the lab document *Campus Wallet, Receipt Backup and Recovery — Full Lab Tutorial* (Part B, B1–B9).
It is built on **my own endterm code** (MinIO backup/restore with a SHA-256 catalogue) rather than the Part C
reference files. The table at the end maps each lab command to its equivalent here.

## Architecture

```
                          http://127.0.0.1:8000  (Swagger: /docs)   X-Admin-Token on every write
  client / scripts ───────────────────────────────► api (FastAPI)
                                                     │ transfer = ONE transaction:
                                                     │  idempotency check → lock 2 accounts (sorted) → balance check
                                                     │  → transfer row → DEBIT + CREDIT entries → 2 balances
                                                     │  → receipt row PENDING (outbox) → COMMIT
          ┌──────────────────────────────────────────┴───────────────────────────────┐
          ▼                                                                          ▼
 ┌────────────── YugabyteDB, RF = 3 (Raft per tablet) ──────────────┐         MinIO (S3)
 │  yb1  ◄──Raft──►  yb2  ◄──Raft──►  yb3                            │   campus-originals/originals/<RUN_ID>/<file_id>/<name>
 │  accounts · transfers · ledger_entries · receipts                 │   campus-backups/backups/<RUN_ID>/<file_id>/<sha256>
 │  files · backups · backup_jobs · events  (file catalogue)         │            ▲
 └───────────────────────────────────────────────────────────────────┘            │
          ▲  1. PENDING receipt → render JSON → store + catalogue + backup job       │
          │  2. claim backup job (UPDATE … RETURNING, 15 s lease) → copy → verify ──┘
     backup-worker-1, backup-worker-2
```

| Service | Role |
|---|---|
| `yb1`, `yb2`, `yb3` | YugabyteDB 2026.1.3.2-b1 nodes (yb-master + yb-tserver each). Any 2 of 3 form a Raft majority |
| `db-init` | one-shot: waits for the cluster, creates/upgrades the tables and the `campus_test` database |
| `minio`, `storage-init` | object storage + private buckets with versioning on backups (endterm) |
| `api` | REST API; connects with `host=yb1,yb2,yb3` + `load_balance_hosts=random` |
| `backup-worker-1`, `backup-worker-2` | generate receipts from the outbox, back up and verify files; share one job queue |

### Code map

| File | What it does |
|---|---|
| `app/wallet.py` | accounts, **transfer** (atomic, idempotent, locked, writes the pending receipt), reconciliation, ledger snapshot |
| `app/receipts.py` | deterministic JSON receipt, UUID v5 file id, generation from the outbox, verify by regeneration |
| `app/db.py` | connection pool, `transaction()` with retry on 40001 / deadlock / lost node |
| `app/schema.py`, `app/init_db.py` | YSQL schema (+ upgrades) and one-shot setup |
| `app/pg_catalogue.py` | endterm catalogue on YugabyteDB (job queue with lease + fencing) |
| `app/catalogue.py` | endterm catalogue on SQLite (unit tests / endterm mode) |
| `app/service.py` | endterm backup/verify/delete/restore logic (+ `store_generated` for receipts) |
| `app/worker.py` | worker loop: pending receipt → else claim backup job → fenced finish |
| `app/main.py` | HTTP routes, admin token, money parsing |
| `scripts/` | live demo + experiments + manifest (standard-library Python, run on the host) |
| `tests/` | unit, wallet (real DB) and integration (real stack) tests |
| `evidence/` | raw results of my runs and `run_manifest.txt` |

## Quick start

Requirements: Docker Desktop with **at least 6–8 GB RAM** (Settings → Resources), Git, Python 3.9+ on the host
for the scripts (no packages needed).

```powershell
git clone <this repo>; cd campus-wallet-backup
copy .env.example .env      # set RUN_ID (your own!), ADMIN_TOKEN, MINIO_ROOT_PASSWORD
docker compose down -v      # ONLY if you started an older version before: wipes old test data
docker compose up -d --build                 # first start 2-4 min: the 3 DB nodes join one by one
docker compose ps                            # yb1-3, minio, api, backup-worker-1/2 up; db-init, storage-init exited (0)
curl.exe http://127.0.0.1:8000/health        # status ok + your RUN_ID
```

**Starting again later** (after `docker compose down`, a reboot, or an `up` that failed with
"container campus-wallet-yb1-1 is unhealthy"): use

```powershell
python scripts/cluster_up.py                 # starts yb1, yb2, yb3 together, waits until healthy, then the rest
```

Why: in `docker-compose.yml` yb2 waits for yb1 to be healthy (needed for the very first start, when yb1 is the
only master). Once the cluster has three masters, yb1 alone has no Raft majority (needs 2 of 3), never becomes
healthy, and plain `docker compose up -d` waits ~5 minutes and fails.

Use `127.0.0.1`, not `localhost`, on Windows: `localhost` first tries IPv6 `::1`, the ports are bound to IPv4
only, and every new connection loses ~2 s (measured: see "Lessons learned").

In PowerShell, load the token once for curl: `$T = (Select-String '^ADMIN_TOKEN=' .env).Line.Split('=',2)[1]`.
The Python scripts read `ADMIN_TOKEN` and `RUN_ID` from `.env` by themselves.

## Step by step (B1–B9)

**B1. Three-node YugabyteDB**
```powershell
docker compose exec yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -c "SELECT host,port,node_type,cloud,region,zone FROM yb_servers() ORDER BY host;"
docker compose exec yb1 bin/yugabyted status --base_dir=/home/yugabyte/yb_data     # Replication Factor: 3
curl.exe http://127.0.0.1:8000/cluster
```
Tablet leaders: YugabyteDB UI http://127.0.0.1:15433 (Tablets view) or the master UI http://127.0.0.1:7000.
If the status shows RF 1, run `docker compose exec yb1 bin/yugabyted configure data_placement --rf=3 --base_dir=/home/yugabyte/yb_data`.

**B2–B4, B7. Live demo** (accounts → transfer → idempotent retry → last-balance race → receipt → backup → loss + restore → reconciliation)
```powershell
python scripts/final_demo.py        # Enter between steps; --no-pause for one go
```

**B2–B3 by hand with curl** (amounts are strings in KZT)
```powershell
curl.exe -X POST 127.0.0.1:8000/accounts -H "X-Admin-Token: $T" -H "Content-Type: application/json" -d '{\"owner_name\":\"Alice\",\"initial_balance\":\"1000.00\"}'
curl.exe -X POST 127.0.0.1:8000/accounts -H "X-Admin-Token: $T" -H "Content-Type: application/json" -d '{\"owner_name\":\"Bob\",\"initial_balance\":\"100.00\"}'
curl.exe -i -X POST 127.0.0.1:8000/transfers -H "X-Admin-Token: $T" -H "Idempotency-Key: pay-RUNID-001" -H "Content-Type: application/json" -d '{\"from_account\":\"<alice>\",\"to_account\":\"<bob>\",\"amount\":\"25.00\"}'
# run the transfer again: HTTP 200, Idempotent-Replayed: true, same transfer id, money moved once
curl.exe 127.0.0.1:8000/accounts
curl.exe 127.0.0.1:8000/ledger/<transfer_id>          # one DEBIT and one CREDIT
curl.exe 127.0.0.1:8000/transfers/<transfer_id>       # receipt state PENDING → UPLOADED → BACKED_UP, status RECEIPT_READY
```

**B4. Receipt and its backup**
```powershell
curl.exe 127.0.0.1:8000/transfers/<transfer_id>/receipt                      # the JSON receipt
curl.exe -L 127.0.0.1:8000/files/<receipt_file_id>/download/original -o receipt-original.json
curl.exe -L 127.0.0.1:8000/files/<receipt_file_id>/download/backup -o receipt-backup.json
Get-FileHash receipt-original.json, receipt-backup.json -Algorithm SHA256
curl.exe 127.0.0.1:8000/transfers/<transfer_id>/receipt/verify               # regenerated = catalogue = original = backup
```

**B5. Worker crash + lease recovery**
```powershell
python scripts/worker_crash_demo.py   # kills the worker holding the job; the other one re-claims it after the 15 s lease
```

**B6. Raft failure experiment** (real measurements → `evidence/`)
```powershell
python scripts/raft_experiment.py                                # kill 1 of 3 nodes (the yb-master leader) under load
python scripts/raft_experiment.py --scenario two-nodes           # kill 2 of 3 → no majority → writes stop, then recover
python scripts/raft_experiment.py --target yb2                   # the lab's choice of node
```

**B7. Reconciliation + tests**
```powershell
curl.exe http://127.0.0.1:8000/wallet/reconcile
docker compose exec api pytest -v        # unit (SQLite + YugabyteDB catalogue), wallet tests, integration tests
```

**B8. Redeploy, data survives**
```powershell
python scripts/redeploy_check.py   # snapshot → docker compose down → cluster_up → snapshot; ledger SHA-256 must match
```
Never use `docker compose down -v` once you have real results: `-v` deletes the volumes.

**B9. Load test at three levels** (lab setup: 1, 5, 10 clients × 50 transfers of 1.00)
```powershell
python scripts/loadtest.py         # evidence/loadtest-*.json, .md and .svg (the graph for slide 10)
```

**Run manifest** (Part D1), as the very last step after the final commit:
```powershell
python scripts/make_manifest.py --name "Your Name" --student-id 123456 --run-tests
```

## API

| Method | Path | Meaning |
|---|---|---|
| GET | `/health` | status, buckets, database, **RUN_ID** |
| POST | `/accounts` | `{"owner_name":"Alice","initial_balance":"1000.00"}` → 201 (initial balance = top-up from the treasury) |
| GET | `/accounts`, `/accounts/{id}` | balances (`balance` in tiyn, `balance_kzt` as text), ledger balance |
| POST | `/accounts/{id}/topup` | `{"amount":"50.00"}` + `Idempotency-Key` |
| POST | `/transfers` | `{"from_account","to_account","amount":"25.00","description"}` + `Idempotency-Key` → 201 new / 200 replay |
| GET | `/transfers/{id}` | transfer + 2 entries + receipt state |
| GET | `/ledger/{transfer_id}` | the DEBIT and CREDIT entries |
| GET | `/transfers/by-key/{key}` | look a transfer up by its Idempotency-Key |
| GET / POST | `/transfers/{id}/receipt` | download the JSON receipt / generate it now (normally a worker does) |
| GET | `/transfers/{id}/receipt/verify` | regenerate from the ledger and compare with catalogue, original and backup |
| GET | `/wallet/reconcile` | all money invariants on one snapshot (`?repair_receipts=true`) |
| GET | `/wallet/snapshot` | counts + SHA-256 of the whole ledger |
| GET | `/cluster` | YugabyteDB nodes (`yb_servers()`) |
| GET | `/files/{id}/download/{original\|backup\|restored}` | a copy with its key and SHA-256 in headers |
| | `/files…`, `/jobs…` | endterm routes (`POST /files/{id}/backup?slow_seconds=N` = demo delay) |

Writes need `X-Admin-Token`. Money in requests is a string with up to 2 decimals ("25.00"); it is stored as
integer tiyn (1 KZT = 100 tiyn), never as a float. Errors look like `{"error": "<code>", "detail": "..."}`:
400 invalid input / missing key, 401 no token, 404 unknown account, 409 `insufficient_funds` or `idempotency_key_reused`.

## Design decisions

**Atomicity (double entry + outbox).** One transaction writes the transfer row, a DEBIT and a CREDIT entry, both
balance updates and the PENDING receipt row. Either all of them commit or none does. The entries of every
transfer sum to 0, and the treasury is the only account allowed below zero, so the sum of all balances is always 0.

**Idempotency.** `transfers.idempotency_key` is `UNIQUE`. The transaction first looks the key up: same key + same
request fingerprint returns the stored transfer (200, `replayed`), and same key + different body returns 409. Two
parallel requests with one key cannot both insert. The transfer id is chosen before the first attempt, so a retry
after a lost COMMIT never moves money twice.

**Concurrency control.** `SELECT … FOR UPDATE` on both accounts **in sorted id order**: transfers touching the
same account are serialised (no overdraft, no lost update), and A→B / B→A cannot deadlock. `CHECK (balance >= 0)` is
the last safety net. Conflicts (40001) are retried with jittered backoff.

**Deterministic receipts.** The JSON is built only from stored data (RUN_ID, transfer, entries, owners; sorted
keys; no clock, no randomness), and its file id is UUID v5(transfer id). A worker that crashes and runs again writes the same bytes
under the same id instead of a second receipt, and a restored receipt can be checked against the ledger.

**Worker lease + fencing.** Claiming a job is one atomic `UPDATE … RETURNING` (the condition is repeated in the
outer `WHERE`). A `running` job older than `JOB_LEASE_SECONDS` (15 s) can be re-claimed with `attempts + 1`.
Finishing is fenced on `(claimed_by, attempts)`, so a stale worker cannot overwrite the new owner's completion.

**Raft / failures.** YugabyteDB splits each table into tablets, and **every tablet is its own Raft group with its own
leader**. With RF=3 a write commits once 2 of 3 replicas have it. One node down: the tablets it led elect new leaders
on the other two and writes continue after a short pause. Two nodes down: no majority, so writes fail honestly (no fake
success) until a node returns.

## Tests

```powershell
docker compose exec api pytest -v                    # everything (78 tests)
docker compose exec api pytest tests/test_wallet.py -v
docker compose exec api pytest -m integration -v     # real stack over HTTP
```

## Known limitations

* All three DB nodes, MinIO and the app share **one host and one disk**: the cluster survives a container
  failure, not the loss of the laptop. A Docker volume is not a backup.
* **MinIO/DB consistency boundary:** MinIO is outside the database transaction. The outbox row makes sure every
  committed transfer gets its receipt, but the file appears a few seconds later, and only while a worker runs.
* RF=3 tolerates **one** node failure, not two.
* Workers have no lease heartbeat. A job longer than the lease could be taken over while still running; fencing
  keeps the result correct, but the work is repeated.
* The app uses the default YSQL user and the MinIO root keys. That is acceptable only because every port is
  bound to 127.0.0.1 and writes need the admin token.
* Load numbers come from one laptop running 9 containers.
* A full restart of an existing cluster needs `scripts/cluster_up.py` (see Quick start); plain
  `docker compose up -d` deadlocks on the `depends_on: service_healthy` chain.

## Lessons learned (found while running the experiments)

1. **Read restart under load.** `/wallet/reconcile` ran 7 queries in one REPEATABLE READ transaction while the
   workers kept writing; YugabyteDB answered `40001 Restart read required` (clock skew between nodes) on every
   retry. Fix: read-only checks use `SERIALIZABLE READ ONLY DEFERRABLE`, as the YugabyteDB docs recommend
   (it waits out the max clock skew once and then reads without restarts).
2. **Restarting two nodes.** `docker compose start yb2` waited for yb1 to be healthy, yb1 could not be healthy
   without yb2: the experiment script hung. Fix: start killed nodes with plain `docker start`.
3. **Full restart.** Same chain after `docker compose down`: fixed by `scripts/cluster_up.py`.
4. **The 2-second tail was the client.** The first load test showed p99 ≈ 2.1 s even with one client; the API logs
   had no retries, and the number of slow requests equalled the number of clients (one per new connection).
   Windows tried `localhost` → IPv6 `::1` first. With `127.0.0.1`: p99 73 / 191 / 472 ms instead of ~2150 ms,
   throughput 27 / 47 / 49 instead of 12.5 / 17.9 / 17.8 transfers/s. Both runs are kept in `evidence/`.

## Lab command → this repository

| Lab | Here |
|---|---|
| `docker compose --profile cluster up -d` | `docker compose up -d` (all services are on by default; the profile flag is harmless) |
| services `yb1 yb2 yb3 backup-worker-1 backup-worker-2` | same names |
| `RUN_ID`, `ADMIN_TOKEN` in `.env`, `X-Admin-Token` header | same |
| one bucket with `originals/` and `backups/` prefixes | two private buckets, keys `originals/<RUN_ID>/…` and `backups/<RUN_ID>/<file_id>/<sha256>` (from my endterm) |
| `POST /files?owner_name=…` | `POST /files` (endterm upload, unchanged) |
| file BACKED_UP / job VERIFIED | file `backed_up` / job `done` with a verified backup row |
| `scripts/simulate_loss.py <key>` | `DELETE /files/{id}/original` (refused unless a verified backup exists) |
| `scripts/load_transfers.py` | `scripts/loadtest.py` (same levels: 1, 5, 10 clients × 50) |
| `WORKER_DELAY_SECONDS=10` | `POST /files/{id}/backup?slow_seconds=25` (per job, no restart needed) |
| `tests/test_integration.py` (6 tests) | `tests/test_integration_*.py` (15) + unit and wallet tests |

## AI assistance

Parts of the code, scripts and documentation were drafted with the help of an AI assistant (Claude).
I ran every test and experiment myself, the numbers in the report come from my own runs (`evidence/`), and I can
explain and modify every part.

## Sources

* Lab document: Campus Wallet, Receipt Backup and Recovery — Full Lab Tutorial
* YugabyteDB docs: Docker quick start, scaling tutorial, yugabyted, yb-admin — https://docs.yugabyte.com
* PostgreSQL docs: explicit locking (`SELECT … FOR UPDATE`), transaction isolation — https://www.postgresql.org/docs/
* libpq multiple hosts and `load_balance_hosts` — https://www.postgresql.org/docs/current/libpq-connect.html
* psycopg 3 and psycopg_pool — https://www.psycopg.org/psycopg3/docs/
* MinIO — https://docs.min.io/ ; boto3, FastAPI (see endterm report)
