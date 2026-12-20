"""Database schema for the integrated system (YugabyteDB YSQL / PostgreSQL).

Two groups of tables live in the same distributed database:

Wallet (final project)
    accounts        one row per wallet; `balance` is a cached value, the
                    ledger is the source of truth (reconciliation compares them)
    transfers       one row per money movement; `idempotency_key` is UNIQUE,
                    so the same request can never create two transfers
    ledger_entries  double-entry: every transfer has exactly two rows,
                    -amount on the payer and +amount on the payee (sum = 0)
    receipts        transfer -> receipt file. Written as PENDING in the SAME transaction as the
                    transfer (an outbox row); a worker then generates the JSON receipt,
                    uploads it and marks it UPLOADED, and the transfer RECEIPT_READY

File catalogue (endterm subsystem, moved from SQLite)
    files, backups, backup_jobs, events - same meaning as in the endterm.

Statements run one by one in autocommit mode (YugabyteDB handles DDL best
that way) and only from the one-shot `db-init` container, never from several
containers at once.
"""

TREASURY_ACCOUNT_ID = "00000000-0000-4000-8000-000000000001"

SCHEMA_STATEMENTS = [
    # ------------------------------------------------------------------ wallet
    """CREATE TABLE IF NOT EXISTS accounts (
        id          UUID PRIMARY KEY,
        owner       TEXT NOT NULL CHECK (length(owner) BETWEEN 1 AND 100),
        currency    TEXT NOT NULL DEFAULT 'KZT',
        is_system   BOOLEAN NOT NULL DEFAULT FALSE,
        balance     BIGINT NOT NULL DEFAULT 0,          -- minor units (tiyn), cached
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT balance_not_negative CHECK (is_system OR balance >= 0)
    )""",
    """CREATE TABLE IF NOT EXISTS transfers (
        id              UUID PRIMARY KEY,
        run_id          TEXT NOT NULL,
        idempotency_key TEXT NOT NULL UNIQUE,
        request_hash    TEXT NOT NULL,
        from_account    UUID NOT NULL REFERENCES accounts(id),
        to_account      UUID NOT NULL REFERENCES accounts(id),
        amount          BIGINT NOT NULL CHECK (amount > 0),
        currency        TEXT NOT NULL,
        description     TEXT NOT NULL DEFAULT '',
        status          TEXT NOT NULL DEFAULT 'RECEIPT_PENDING'
                        CHECK (status IN ('RECEIPT_PENDING', 'RECEIPT_READY')),
        created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT different_accounts CHECK (from_account <> to_account)
    )""",
    """CREATE TABLE IF NOT EXISTS ledger_entries (
        id            UUID PRIMARY KEY,
        transfer_id   UUID NOT NULL REFERENCES transfers(id),
        account_id    UUID NOT NULL REFERENCES accounts(id),
        side          TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
        amount        BIGINT NOT NULL,                   -- debit < 0, credit > 0
        balance_after BIGINT NOT NULL,
        created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT sign_matches_side CHECK ((side = 'debit' AND amount < 0) OR (side = 'credit' AND amount > 0))
    )""",
    "CREATE INDEX IF NOT EXISTS idx_entries_account ON ledger_entries (account_id)",
    "CREATE INDEX IF NOT EXISTS idx_entries_transfer ON ledger_entries (transfer_id)",
    """CREATE TABLE IF NOT EXISTS receipts (
        transfer_id UUID PRIMARY KEY REFERENCES transfers(id),
        file_id     TEXT NOT NULL,
        status      TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'UPLOADED')),
        sha256      TEXT CHECK (sha256 IS NULL OR length(sha256) = 64),
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        uploaded_at TIMESTAMPTZ
    )""",
    # ------------------------------------------------------------------ catalogue (endterm)
    """CREATE TABLE IF NOT EXISTS files (
        id              TEXT PRIMARY KEY,
        run_id          TEXT NOT NULL DEFAULT 'local',
        original_name   TEXT NOT NULL,
        content_type    TEXT NOT NULL,
        size_bytes      BIGINT NOT NULL CHECK (size_bytes > 0),
        sha256          TEXT NOT NULL CHECK (length(sha256) = 64),
        original_bucket TEXT NOT NULL,
        original_key    TEXT NOT NULL,
        status          TEXT NOT NULL,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS backups (
        id          BIGSERIAL PRIMARY KEY,
        file_id     TEXT NOT NULL REFERENCES files(id),
        bucket      TEXT NOT NULL,
        object_key  TEXT NOT NULL,
        sha256      TEXT NOT NULL,
        size_bytes  BIGINT NOT NULL,
        verified    BOOLEAN NOT NULL DEFAULT FALSE,
        verified_at TIMESTAMPTZ,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_backups_file ON backups (file_id)",
    """CREATE TABLE IF NOT EXISTS backup_jobs (
        id           BIGSERIAL PRIMARY KEY,
        file_id      TEXT NOT NULL REFERENCES files(id),
        status       TEXT NOT NULL CHECK (status IN ('pending', 'running', 'done', 'failed')),
        attempts     INTEGER NOT NULL DEFAULT 0,
        claimed_by   TEXT,
        claimed_at   TIMESTAMPTZ,
        finished_at  TIMESTAMPTZ,
        error        TEXT,
        slow_seconds INTEGER NOT NULL DEFAULT 0,   -- demo only: worker sleeps mid-job so it can be killed
        created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_jobs_status ON backup_jobs (status)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_file ON backup_jobs (file_id)",
    # at most ONE active (pending/running) job per file, enforced by the database itself
    """CREATE UNIQUE INDEX IF NOT EXISTS uq_active_job_per_file ON backup_jobs (file_id)
        WHERE status IN ('pending', 'running')""",
    """CREATE TABLE IF NOT EXISTS events (
        id         BIGSERIAL PRIMARY KEY,
        file_id    TEXT,
        event      TEXT NOT NULL,
        detail     JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_events_file ON events (file_id)",
    # ------------------------------------------------------------------ upgrades
    # A database created by an earlier version of this project gains the new columns
    # (existing transfers already had their receipts, hence RECEIPT_READY / UPLOADED).
    "ALTER TABLE transfers ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'local'",
    "ALTER TABLE transfers ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'RECEIPT_READY'",
    "ALTER TABLE receipts ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'UPLOADED'",
    "ALTER TABLE receipts ADD COLUMN IF NOT EXISTS uploaded_at TIMESTAMPTZ",
    "ALTER TABLE receipts ALTER COLUMN sha256 DROP NOT NULL",
    "ALTER TABLE files ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'local'",
    "CREATE INDEX IF NOT EXISTS idx_receipts_status ON receipts (status)",
    # ------------------------------------------------------------------ seed
    # The treasury is the only account allowed to go negative: top-ups are transfers from it,
    # so SUM(all balances) is always 0 - money is never created out of nothing.
    f"""INSERT INTO accounts (id, owner, currency, is_system, balance)
        VALUES ('{TREASURY_ACCOUNT_ID}', 'campus-treasury', 'KZT', TRUE, 0)
        ON CONFLICT (id) DO NOTHING""",
]

TABLES_IN_DELETE_ORDER = ["receipts", "ledger_entries", "transfers", "events", "backup_jobs", "backups",
                          "files", "accounts"]


def apply_schema(conn) -> None:
    """conn must be in autocommit mode."""
    for statement in SCHEMA_STATEMENTS:
        conn.execute(statement)
