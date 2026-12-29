"""Independent survivor and replacement workers for storage resilience V6."""

from __future__ import annotations

import argparse
import json
import os
import time
import traceback
from pathlib import Path
from typing import Any

from plugpull.core.clock import SystemClock
from plugpull.core.types import (
    Claim,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.harness.storage_process_crash_v5 import (
    _budget_request,
    _complete,
    _effect_state,
    _event_types,
    _make_spec,
)
from plugpull.storage.sqlite import SQLiteStorage


def _open_storage(backend: str, sqlite_path: Path | None, schema: str | None) -> Any:
    if backend == "sqlite":
        if sqlite_path is None:
            raise ValueError("SQLite workers require --sqlite-path")
        storage = SQLiteStorage(
            sqlite_path,
            clock=SystemClock(),
            settle_window_seconds=10.0,
            max_attempts=3,
        )
        return storage

    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN")
    if not dsn or not schema:
        raise ValueError("PostgreSQL workers require PLUGPULL_TEST_POSTGRES_DSN and --schema")
    from plugpull.storage.postgres import PostgresStorage

    storage = PostgresStorage(
        dsn,
        clock=SystemClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
        schema=schema,
    )
    return storage


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    """Publish a JSON snapshot, retrying transient Windows reader locks.

    The parent process polls survivor progress files while workers replace them.
    Windows can reject ``os.replace`` briefly when a reader has the destination
    open without delete sharing. Retrying keeps publication atomic without
    exposing partially-written progress documents to the parent.
    """
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    try:
        for attempt in range(8):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 7:
                    raise
                time.sleep(min(0.005 * (2**attempt), 0.05))
    finally:
        temporary.unlink(missing_ok=True)


def _wait_for_file(path: Path, timeout_seconds: float, description: str) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {description}: {path}")
        time.sleep(0.005)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="PlugPull V6 independent storage worker")
    parser.add_argument("--role", choices=("survivor", "recover"), required=True)
    parser.add_argument("--backend", choices=("sqlite", "postgres"), required=True)
    parser.add_argument("--sqlite-path", type=Path)
    parser.add_argument("--schema")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--repetition", type=int, required=True)
    parser.add_argument("--budget-key", required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--go-file", type=Path, required=True)

    parser.add_argument("--worker-index", type=int)
    parser.add_argument("--worker-id", type=int)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--progress-file", type=Path)
    parser.add_argument("--summary-file", type=Path)
    parser.add_argument("--error-file", type=Path)
    parser.add_argument("--max-operations", type=int, default=10000)

    parser.add_argument("--stage", choices=("intent", "claim", "complete"))
    parser.add_argument("--point")
    parser.add_argument("--probe-name")
    parser.add_argument("--probe-index", type=int)
    parser.add_argument("--effect-id")
    parser.add_argument("--recovery-result-file", type=Path)
    parser.add_argument("--release-file", type=Path)
    parser.add_argument("--recovery-hold-ms", type=int, default=20)
    return parser


def _run_survivor(args: argparse.Namespace, storage: Any) -> int:
    required = (
        args.worker_index is not None,
        args.worker_id is not None,
        args.stop_file is not None,
        args.progress_file is not None,
        args.summary_file is not None,
        args.error_file is not None,
    )
    if not all(required):
        raise ValueError("survivor role is missing worker/progress/stop arguments")

    args.ready_file.parent.mkdir(parents=True, exist_ok=True)
    args.ready_file.touch()
    _wait_for_file(args.go_file, 30.0, "survivor start gate")

    completed = 0
    started = time.perf_counter()
    phase = "wait_for_start"
    try:
        while completed < args.max_operations and not args.stop_file.exists():
            operation = completed
            phase = "record_intent"
            spec = _make_spec(
                run_id=args.run_id,
                seed=args.seed,
                worker_id=args.worker_id,
                epoch=args.repetition,
                operation=operation,
                lane=f"v6-survivor-{args.worker_index}",
            )
            effect = storage.record_intent(spec, [_budget_request(args.budget_key)]).effect
            phase = "record_policy_decision"
            storage.record_policy_decision(
                effect.effect_id,
                PolicyDecision(
                    PolicyDecisionKind.ALLOW,
                    "storage-differential-resilience-v6",
                    "independent-survivor-worker",
                ),
            )
            phase = "claim_execution"
            claim = storage.claim_execution(
                effect.effect_id,
                f"v6-survivor-{args.worker_index}",
                ttl=300.0,
            )
            if not isinstance(claim, Claim):
                raise RuntimeError(f"Survivor failed to claim its effect: {claim!r}")
            phase = "complete_effect"
            result = storage.complete(
                effect.effect_id,
                claim.fence,
                ExecutionOutcome(
                    OutcomeKind.COMMITTED,
                    {
                        "v6_survivor": True,
                        "worker_index": args.worker_index,
                        "operation": operation,
                    },
                    provider_ref=(
                        f"v6-survivor-{args.seed}-{args.repetition}-"
                        f"{args.worker_index}-{operation}"
                    ),
                ),
            )
            result_state = getattr(getattr(result, "state", None), "value", None)
            if result_state != "COMMITTED":
                raise RuntimeError(f"Survivor completion was not committed: {result!r}")
            completed += 1
            phase = "publish_progress"
            _atomic_json(
                args.progress_file,
                {
                    "worker_index": args.worker_index,
                    "completed": completed,
                    "last_effect_id": effect.effect_id,
                    "last_completed_monotonic": time.monotonic(),
                },
            )
            # Keep process traffic sustained but avoid a hot loop starving the
            # parent/replacement workers on small CI and developer machines.
            time.sleep(0.001)
    except BaseException as exc:
        _atomic_json(
            args.error_file,
            {
                "worker_index": args.worker_index,
                "completed": completed,
                "phase": phase,
                "error": repr(exc),
                "traceback": traceback.format_exc(),
            },
        )
        raise

    _atomic_json(
        args.summary_file,
        {
            "worker_index": args.worker_index,
            "completed": completed,
            "duration_seconds": round(time.perf_counter() - started, 6),
            "stopped_by_parent": args.stop_file.exists(),
        },
    )
    return 0


def _run_recovery(args: argparse.Namespace, storage: Any) -> int:
    if (
        args.stage is None
        or args.point is None
        or args.probe_name is None
        or args.probe_index is None
    ):
        raise ValueError("recover role is missing crash-probe metadata")
    if args.recovery_result_file is None or args.release_file is None:
        raise ValueError("recover role requires --recovery-result-file and --release-file")
    if args.recovery_hold_ms < 0 or args.recovery_hold_ms > 5000:
        raise ValueError("recovery-hold-ms must be between 0 and 5000")

    args.ready_file.parent.mkdir(parents=True, exist_ok=True)
    args.ready_file.touch()
    _wait_for_file(args.go_file, 30.0, "replacement recovery start gate")
    # This delay intentionally keeps the replacement process alive while the
    # independent survivor processes continue database work.
    if args.recovery_hold_ms:
        time.sleep(args.recovery_hold_ms / 1000.0)

    effect_id = args.effect_id
    retry_created: bool | None = None
    if args.stage == "intent":
        spec = _make_spec(
            run_id=args.run_id,
            seed=args.seed,
            worker_id=-1000 - args.probe_index,
            epoch=args.repetition,
            operation=args.probe_index,
            lane=f"process-crash-{args.probe_name}",
        )
        retried = storage.record_intent(spec, [_budget_request(args.budget_key)])
        retry_created = bool(retried.created)
        expected_created = args.point == "intent.mid_txn"
        if retry_created is not expected_created:
            raise RuntimeError(
                f"Intent replacement created={retry_created}; expected {expected_created}"
            )
        effect_id = retried.effect.effect_id
        storage.record_policy_decision(
            effect_id,
            PolicyDecision(
                PolicyDecisionKind.ALLOW,
                "storage-differential-resilience-v6",
                "replacement-recovery-worker",
            ),
        )
        claim = storage.claim_execution(effect_id, "v6-intent-replacement", ttl=300.0)
        if not isinstance(claim, Claim):
            raise RuntimeError(f"Intent replacement could not claim effect: {claim!r}")
        _complete(
            storage,
            effect_id,
            claim.fence,
            f"v6-recovered-{args.seed}-{args.repetition}-{args.probe_index}",
            args.probe_name,
        )
    else:
        if not effect_id:
            raise ValueError("claim/complete recovery requires --effect-id")
        current = _effect_state(storage, effect_id)
        if args.stage == "claim":
            if current["state"] == "INTENDED":
                claim = storage.claim_execution(effect_id, "v6-claim-replacement", ttl=300.0)
                if not isinstance(claim, Claim):
                    raise RuntimeError(f"Claim replacement could not acquire effect: {claim!r}")
                fence = claim.fence
            elif current["state"] == "EXECUTING":
                fence = current["fence"]
            else:
                raise RuntimeError(f"Unexpected claim recovery state: {current}")
            _complete(
                storage,
                effect_id,
                fence,
                f"v6-recovered-{args.seed}-{args.repetition}-{args.probe_index}",
                args.probe_name,
            )
        else:
            if current["state"] == "EXECUTING":
                _complete(
                    storage,
                    effect_id,
                    current["fence"],
                    f"v6-recovered-{args.seed}-{args.repetition}-{args.probe_index}",
                    args.probe_name,
                )
            elif current["state"] != "COMMITTED":
                raise RuntimeError(f"Unexpected completion recovery state: {current}")

    if not effect_id:
        raise RuntimeError("Replacement recovery did not resolve an effect id")
    final_state = _effect_state(storage, effect_id)
    if final_state["state"] != "COMMITTED":
        raise RuntimeError(f"Replacement worker did not commit effect: {final_state}")
    result = {
        "probe": args.probe_name,
        "stage": args.stage,
        "effect_id": effect_id,
        "retry_created": retry_created,
        "recovered_state": final_state["state"],
        "effect": final_state,
        "event_types": _event_types(storage, effect_id),
    }
    _atomic_json(args.recovery_result_file, result)
    _wait_for_file(args.release_file, 90.0, "replacement worker release gate")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    storage = _open_storage(args.backend, args.sqlite_path, args.schema)
    try:
        if args.role == "survivor":
            return _run_survivor(args, storage)
        return _run_recovery(args, storage)
    finally:
        storage.close()


if __name__ == "__main__":
    raise SystemExit(main())
