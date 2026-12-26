from __future__ import annotations

from pathlib import Path

import pytest

from plugpull.failpoints.catalog import FailpointCatalog


def test_catalog_discovers_literal_calls_and_dynamic_calls(tmp_path: Path) -> None:
    source = tmp_path / "runtime.py"
    source.write_text(
        "from plugpull.failpoints import fp\n"
        "fp('intent.after_commit')\n"
        "fp(name_from_config)\n"
        "failpoints.fp('claim.after_commit')\n",
        encoding="utf-8",
    )

    catalog = FailpointCatalog.scan(tmp_path)

    assert catalog.points == ("claim.after_commit", "intent.after_commit")
    assert len(catalog.files_scanned) == 1
    assert len(catalog.dynamic_references) == 1
    assert catalog.dynamic_references[0].line == 3


def test_catalog_reports_missing_points_and_honors_wildcards(tmp_path: Path) -> None:
    (tmp_path / "runtime.py").write_text(
        "fp('compensate.after_commit')\nfp('intent.after_commit')\n",
        encoding="utf-8",
    )
    catalog = FailpointCatalog.scan(tmp_path)

    assert catalog.missing_from({"compensate.*"}) == ("intent.after_commit",)
    assert catalog.missing_from({"compensate.*", "intent.after_commit"}) == ()


def test_catalog_fails_closed_on_invalid_python_files(tmp_path: Path) -> None:
    (tmp_path / "broken.py").write_text("def broken(:\n", encoding="utf-8")

    with pytest.raises(SyntaxError):
        FailpointCatalog.scan(tmp_path)
