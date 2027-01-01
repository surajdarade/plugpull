"""Worker for active-connection PostgreSQL network fault probes in V10."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from plugpull.storage.postgres import PostgresStorage


def _write_result(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def _wait_for_query_release(path: Path, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if path.is_file():
            return
        time.sleep(0.01)
    raise TimeoutError("controller did not release the in-flight query probe")


def _run_transaction_probe(args: argparse.Namespace) -> int:
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    if not dsn:
        raise RuntimeError("PLUGPULL_TEST_POSTGRES_DSN is required")

    storage = PostgresStorage(dsn, connect_timeout_seconds=5)
    try:
        try:
            with storage.transaction() as connection:
                connection.execute("SELECT 1")
                backend_row = connection.execute(
                    "SELECT pg_backend_pid() AS backend_pid"
                ).fetchone()
                if backend_row is None:
                    raise RuntimeError("PostgreSQL did not return the probe backend PID")

                args.ready_file.parent.mkdir(parents=True, exist_ok=True)
                args.ready_file.write_text(
                    json.dumps(
                        {
                            "pid": os.getpid(),
                            "backend_pid": int(backend_row["backend_pid"]),
                        }
                    ),
                    encoding="utf-8",
                )

                # Hold this exact PostgreSQL connection open until the controller
                # has sampled proxy counters. This removes the timing race caused
                # by an arbitrary sleep between the ready marker and query send.
                _wait_for_query_release(
                    args.query_gate_file,
                    args.query_gate_timeout,
                )

                connection.execute("SELECT pg_sleep(?)", (args.query_seconds,))

            result = {
                "status": "unexpectedly_completed",
                "pid": os.getpid(),
            }
            exit_code = 2

        except Exception as exc:
            result = {
                "status": "connection_interrupted",
                "error_class": type(exc).__name__,
                "error": str(exc)[:500],
                "pid": os.getpid(),
            }
            exit_code = 0

        _write_result(args.result_file, result)
        return exit_code

    finally:
        storage.close()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("transaction_probe",), required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--result-file", type=Path, required=True)
    parser.add_argument("--query-gate-file", type=Path, required=True)
    parser.add_argument("--query-seconds", type=float, default=20.0)
    parser.add_argument("--query-gate-timeout", type=float, default=30.0)
    return parser


def main() -> int:
    args = _parser().parse_args()

    if args.query_seconds <= 0 or args.query_gate_timeout <= 0:
        print(
            "query duration and gate timeout must be positive",
            file=sys.stderr,
        )
        return 2

    try:
        return _run_transaction_probe(args)
    except Exception as exc:
        print(
            f"V10 PostgreSQL transaction probe failed: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
