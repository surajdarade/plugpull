from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from plugpull.sim.oracle.app import create_app


@pytest.fixture
def oracle_db(tmp_path: Path) -> Path:
    return tmp_path / "oracle-ground-truth.sqlite3"


@pytest.fixture
def client(oracle_db: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.delenv("PLUGPULL_ORACLE_ADMIN_TOKEN", raising=False)
    app = create_app(oracle_db)
    with TestClient(app) as test_client:
        yield test_client
