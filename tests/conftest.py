import pytest
from efb_telegram_master.db import database
from efb_telegram_master.db_runtime import sqlite_database


@pytest.fixture(autouse=True)
def efb_folder(tmp_path, monkeypatch):
    """Each test has an EFB folder of its own, with ETM's database in it."""
    monkeypatch.setenv("EFB_DATA_PATH", str(tmp_path))
    db = sqlite_database(tmp_path / "tgdata.db", {})
    database.initialize(db)
    yield
    db.close_all()
