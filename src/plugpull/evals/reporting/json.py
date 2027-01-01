"""JSON report persistence for evaluation runs."""

from __future__ import annotations

import contextlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from plugpull.evals.models import EvalRun


def write_json_report(run: EvalRun, path: str | Path) -> Path:
    """Write a complete JSON report atomically and return its destination."""

    if not isinstance(run, EvalRun):
        raise TypeError("run must be an EvalRun")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(run.to_dict(), indent=2, sort_keys=True, allow_nan=False) + "\n"
    temp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temp_name = handle.name
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, destination)
        temp_name = None
    finally:
        if temp_name is not None:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temp_name)
    return destination


def read_json_report(path: str | Path) -> dict[str, Any]:
    """Read a report as a plain mapping; schema validation is intentionally separate."""

    source = Path(path)
    value = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("schema_version") != "1.0":
        raise ValueError(f"{source} is not a supported PlugPull eval report")
    return value
