"""One-shot child process for V5 hard-crash injection at storage boundaries."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

from plugpull.core.clock import SystemClock
from plugpull.core.types import Claim
from plugpull.harness.storage_process_crash_v5 import _budget_request, _make_spec, _outcome
from plugpull.storage.postgres import PostgresStorage
from plugpull.storage.sqlite import SQLiteStorage


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Execute one failpoint-armed storage operation.")
    parser.add_argument("--backend", choices=("sqlite", "postgres"), required=True)
    parser.add_argument("--stage", choices=("intent", "claim", "complete"), required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--worker-id", type=int, required=True)
    parser.add_argument("--epoch", type=int, required=True)
    parser.add_argument("--operation", type=int, required=True)
    parser.add_argument("--lane", required=True)
    parser.add_argument("--budget-key", required=True)
    parser.add_argument("--sqlite-path", type=Path)
    parser.add_argument("--schema")
    parser.add_argument("--effect-id")
    parser.add_argument("--fence", type=int)
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--go-file", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    storage: SQLiteStorage | PostgresStorage
    if args.backend == "sqlite":
        if args.sqlite_path is None:
            raise SystemExit("--sqlite-path is required for SQLite workers")
        storage = SQLiteStorage(
            args.sqlite_path,
            clock=SystemClock(),
            settle_window_seconds=10.0,
            max_attempts=3,
        )
    else:
        dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN")
        if not dsn or not args.schema:
            raise SystemExit("PostgreSQL worker requires PLUGPULL_TEST_POSTGRES_DSN and --schema")
        from plugpull.storage.postgres import PostgresStorage

        storage = PostgresStorage(
            dsn,
            clock=SystemClock(),
            settle_window_seconds=10.0,
            max_attempts=3,
            schema=args.schema,
        )

    try:
        # Signal the parent only after the child has constructed its backend
        # client. The parent then releases survivor threads and this worker
        # together, guaranteeing overlapping storage activity.
        args.ready_file.touch()
        deadline = time.monotonic() + 30.0
        while not args.go_file.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("Timed out waiting for process-crash start gate")
            time.sleep(0.005)

        if args.stage == "intent":
            spec = _make_spec(
                run_id=args.run_id,
                seed=args.seed,
                worker_id=args.worker_id,
                epoch=args.epoch,
                operation=args.operation,
                lane=args.lane,
            )
            storage.record_intent(spec, [_budget_request(args.budget_key)])
        elif args.stage == "claim":
            if not args.effect_id:
                raise SystemExit("--effect-id is required for claim workers")
            result = storage.claim_execution(
                args.effect_id, "v5-hard-crash-claim-worker", ttl=300.0
            )
            if not isinstance(result, Claim):
                raise RuntimeError(f"Claim child did not acquire the prepared effect: {result!r}")
        else:
            if not args.effect_id or args.fence is None:
                raise SystemExit("--effect-id and --fence are required for completion workers")
            reference = f"v5-child-{args.seed}-{args.epoch}-{args.operation}"
            storage.complete(
                args.effect_id,
                args.fence,
                _outcome(reference, "hard-process-crash"),
            )
    finally:
        storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
