import pytest

from app.catalogue import Catalogue
from app.service import BackupService
from tests.fakes import FakeStorage

ORIG = "campus-originals"
BACK = "campus-backups"


@pytest.fixture
def storage():
    return FakeStorage()


@pytest.fixture
def catalogue(tmp_path):
    cat = Catalogue(str(tmp_path / "catalogue.db"))
    cat.init_schema()
    return cat


@pytest.fixture
def service(storage, catalogue):
    return BackupService(storage, catalogue, ORIG, BACK, max_upload_bytes=1024 * 1024, auto_backup=True)
