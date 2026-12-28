from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any


def test_fault_matrix_cli_forwards_dedicated_writer_strategy(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    class Report:
        passed = True

        @staticmethod
        def to_dict() -> dict[str, Any]:
            return {"passed": True}

    def fake_run_fault_matrix(config: Any) -> Report:
        captured["config"] = config
        return Report()

    monkeypatch.setattr(cli, "run_fault_matrix", fake_run_fault_matrix)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--fault-matrix",
            "--sqlite-writer-coordination",
            "dedicated_queue",
            "--oracle-url",
            "http://127.0.0.1:8765",
            "--work-dir",
            str(tmp_path / "runs"),
        ],
    )

    assert cli.main() == 0
    assert captured["config"].storage_writer_coordination == "dedicated_queue"
    assert '"passed": true' in capsys.readouterr().out
