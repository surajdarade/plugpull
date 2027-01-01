from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any


def test_adaptive_cli_forwards_policy_configuration(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(cli, "run_adaptive_sqlite_benchmark", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--adaptive-sqlite-benchmark",
            "--oracle-url",
            "http://127.0.0.1:8765",
            "--work-dir",
            str(tmp_path / "runs"),
            "--concurrency-levels",
            "1,10",
            "--adaptive-queue-threshold",
            "10",
            "--adaptive-queue-capacity-per-worker",
            "3",
        ],
    )

    assert cli.main() == 0
    config = captured["config"]
    assert config.concurrency_levels == (1, 10)
    assert config.dedicated_queue_min_concurrency == 10
    assert config.queue_capacity_per_worker == 3
    assert '"passed": true' in capsys.readouterr().out
