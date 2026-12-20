"""Shared fixtures.

* Without TEST_DATABASE_URL: the endterm unit tests run against a temp SQLite file.
* With TEST_DATABASE_URL (set automatically inside the api container, pointing at the
  separate `campus_test` database in YugabyteDB): the SAME endterm tests also run against
  the distributed catalogue, and the wallet tests run. This is how we show the endterm
  backup/recovery subsystem still works inside the integrated system.
"""
import os

import pytest

from app.catalogue import Catalogue
from app.service import BackupService
from tests.fakes import FakeStorage

ORIG = "campus-originals"
BACK = "campus-backups"
TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

CATALOGUE_BACKENDS = ["sqlite"] + (["yugabyte"] if TEST_DATABASE_URL else [])


@pytest.fixture(scope="session")
def database():
    if not TEST_DATABASE_URL:
        pytest.skip("TEST_DATABASE_URL not set (wallet tests need YugabyteDB/PostgreSQL)")
    import psycopg

    from app.db import Database
    from app.schema import apply_schema
    with psycopg.connect(TEST_DATABASE_URL, autocommit=True) as conn:
        apply_schema(conn)
    db = Database(TEST_DATABASE_URL, max_size=30)
    yield db
    db.close()


@pytest.fixture
def clean_db(database):
    """Empty every table (keep the treasury account) before a test."""
    from app.schema import TABLES_IN_DELETE_ORDER, TREASURY_ACCOUNT_ID

    def wipe(c):
        for table in TABLES_IN_DELETE_ORDER:
            if table == "accounts":
                c.execute("DELETE FROM accounts WHERE id <> %s", (TREASURY_ACCOUNT_ID,))
                c.execute("UPDATE accounts SET balance = 0 WHERE id = %s", (TREASURY_ACCOUNT_ID,))
            else:
                c.execute(f"DELETE FROM {table}")
    database.transaction(wipe)
    return database


@pytest.fixture
def storage():
    return FakeStorage()


@pytest.fixture(params=CATALOGUE_BACKENDS)
def catalogue(request, tmp_path):
    if request.param == "sqlite":
        cat = Catalogue(str(tmp_path / "catalogue.db"))
        cat.init_schema()
        return cat
    from app.pg_catalogue import PgCatalogue
    return PgCatalogue(request.getfixturevalue("clean_db"))


@pytest.fixture
def service(storage, catalogue):
    return BackupService(storage, catalogue, ORIG, BACK, max_upload_bytes=1024 * 1024, auto_backup=True)
