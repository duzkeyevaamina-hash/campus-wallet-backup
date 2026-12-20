"""Builds the services from the settings. Used by the API and the worker.

DATABASE_URL set  -> integrated final system: catalogue + wallet in YugabyteDB
DATABASE_URL empty -> endterm mode: SQLite catalogue, no wallet
"""
from __future__ import annotations

from dataclasses import dataclass

from .catalogue import Catalogue
from .config import Settings
from .service import BackupService
from .storage import S3Storage


@dataclass
class Services:
    files: BackupService
    wallet: object | None = None    # WalletService
    receipts: object | None = None  # ReceiptService
    db: object | None = None        # Database


def build_services(s: Settings, pool_max: int | None = None) -> Services:
    storage = S3Storage(s.minio_endpoint, s.s3_access_key, s.s3_secret_key, s.s3_region)
    if not s.database_url:
        catalogue = Catalogue(s.catalogue_path)
        catalogue.init_schema()
        files = BackupService(storage, catalogue, s.originals_bucket, s.backup_bucket, s.max_upload_bytes,
                              s.auto_backup, s.run_id)
        return Services(files=files)

    from .db import Database
    from .pg_catalogue import PgCatalogue
    from .receipts import ReceiptService
    from .wallet import WalletService

    db = Database(s.database_url, max_size=pool_max or s.db_pool_max)
    files = BackupService(storage, PgCatalogue(db), s.originals_bucket, s.backup_bucket, s.max_upload_bytes,
                          s.auto_backup, s.run_id)
    wallet = WalletService(db, run_id=s.run_id)
    return Services(files=files, wallet=wallet, receipts=ReceiptService(wallet, files), db=db)
