"""Run identical deterministic reliability scenarios against SQLite and PostgreSQL.

Invoke with ``python -m plugpull.harness.storage_differential``. PostgreSQL is
required: a one-backend run is useful for unit tests but is not a differential
parity result.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

from plugpull.core.clock import Clock
from plugpull.core.errors import ArgsConflict, BudgetExceeded
from plugpull.core.state_machine import EffectState
from plugpull.core.storage import Storage
from plugpull.core.types import (
    BudgetRequest,
    Claim,
    ClaimDenial,
    ContractClass,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
    ReconcileKind,
    ReconcileResolution,
)
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-reliability-v1"
SCENARIO_NAMES = (
    "intent_idempotency_and_budget_atomicity",
    "exclusive_claim_and_fenced_completion",
    "committed_completion_and_budget_finalization",
    "lease_expiry_and_reconciliation_recovery",
)


class DeterministicClock(Clock):
    """Thread-safe fixed clock shared by the two backend executions."""

    def __init__(self, start: float = 10_000.0) -> None:
        self._value = start
        self._lock = Lock()

    def now(self) -> float:
        with self._lock:
            return self._value

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._value += seconds


def _spec(
    seed: int,
    scenario: str,
    effect_name: str,
    *,
    fingerprint: str = "args-v1",
) -> EffectSpec:
    run_id = f"plugpull-diff-v1-{seed}-{scenario}"
    tool = "issue_refund"
    return EffectSpec(
        effect_key=f"{run_id}/root/{tool}/{effect_name}",
        run_id=run_id,
        scope_path="root",
        tool=tool,
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=f"key-{effect_name}",
        args_fingerprint=fingerprint,
        args_redacted={"order_id": effect_name, "amount": 25},
    )


def _admit(storage: Storage, spec: EffectSpec) -> None:
    storage.begin_run(spec.run_id, f"input-{spec.run_id}")


def _allow(storage: Storage, effect: EffectRecord) -> None:
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "differential-policy-v1"),
    )


def _event_trace(storage: Storage, effect_id: str) -> list[dict[str, Any]]:
    """Return the backend-neutral event projection; discard DB identity values."""

    reader = getattr(storage, "events_for_effect", None)
    if not callable(reader):
        raise TypeError("Differential suite requires relational events_for_effect diagnostics")

    trace: list[dict[str, Any]] = []
    for event in reader(effect_id):
        trace.append(
            {
                "timestamp_unix": float(event["timestamp_unix"]),
                "type": str(event["type"]),
                "from_state": event["from_state"],
                "to_state": event["to_state"],
                "fence": event["fence"],
                # The winning worker is intentionally nondeterministic under
                # contention. Its identity is not a storage-semantic outcome.
                "worker": "worker" if event["worker_id"] is not None else None,
                "payload": event["payload"],
            }
        )
    return trace


def _effect_snapshot(effect: EffectRecord) -> dict[str, Any]:
    return {
        "state": effect.state.value,
        "version": effect.version,
        "fence": effect.fence,
        "attempt_count": effect.attempt_count,
    }


def _integrity(storage: Storage) -> dict[str, Any]:
    report = storage.verify_integrity()
    return {"ok": report.ok, "violations": list(report.violations)}


def _assert_integrity(storage: Storage) -> dict[str, Any]:
    result = _integrity(storage)
    if not result["ok"]:
        raise AssertionError(f"Storage integrity check failed: {result['violations']}")
    return result


def _scenario_intent_idempotency_and_budget_atomicity(
    storage: Storage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = SCENARIO_NAMES[0]
    spec = _spec(seed, scenario, "order-100")
    _admit(storage, spec)
    budget = BudgetRequest("refund-customer-100", 80.0, 9_000.0, 100.0)

    first = storage.record_intent(spec, [budget])
    duplicate = storage.record_intent(spec, [budget])

    conflict_rejected = False
    try:
        storage.record_intent(_spec(seed, scenario, "order-100", fingerprint="args-conflict"))
    except ArgsConflict:
        conflict_rejected = True

    budget_overrun_rejected = False
    overrun = _spec(seed, scenario, "order-101")
    try:
        storage.record_intent(
            overrun,
            [BudgetRequest("refund-customer-100", 30.0, 9_000.0, 100.0)],
        )
    except BudgetExceeded:
        budget_overrun_rejected = True

    if not (first.created and not duplicate.created):
        raise AssertionError("Intent idempotency contract did not hold")
    if first.effect.effect_id != duplicate.effect.effect_id:
        raise AssertionError("Duplicate intent returned a different effect")
    if not conflict_rejected or not budget_overrun_rejected:
        raise AssertionError("Conflict or over-budget intent was not rejected")

    clock.advance(100.0)
    return {
        "first_created": first.created,
        "duplicate_created": duplicate.created,
        "same_effect": first.effect.effect_id == duplicate.effect.effect_id,
        "argument_conflict_rejected": conflict_rejected,
        "budget_overrun_rejected": budget_overrun_rejected,
        "effect": _effect_snapshot(first.effect),
        "events": _event_trace(storage, first.effect.effect_id),
        "integrity": _assert_integrity(storage),
    }


def _scenario_exclusive_claim_and_fenced_completion(
    storage: Storage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = SCENARIO_NAMES[1]
    spec = _spec(seed, scenario, "order-200")
    _admit(storage, spec)
    effect = storage.record_intent(spec).effect
    _allow(storage, effect)

    workers = ("claim-worker-a", "claim-worker-b")
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {
            worker: pool.submit(storage.claim_execution, effect.effect_id, worker, ttl=30.0)
            for worker in workers
        }
        results = {worker: future.result() for worker, future in futures.items()}

    claims = [(worker, result) for worker, result in results.items() if isinstance(result, Claim)]
    denials = [result for result in results.values() if isinstance(result, ClaimDenial)]
    if len(claims) != 1 or len(denials) != 1:
        raise AssertionError(f"Expected one execution winner and one denial, got {results!r}")

    _, claim = claims[0]
    accepted_denials = {"effect_not_intended:EXECUTING", "claim_race_lost"}
    if denials[0].reason not in accepted_denials:
        raise AssertionError(f"Unexpected competing-claim denial: {denials[0].reason}")
    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"refund_id": "refund-200", "amount": 25},
            provider_ref="provider-ref-200",
        ),
    )
    if not isinstance(completed, EffectRecord) or completed.state is not EffectState.COMMITTED:
        raise AssertionError("The winning execution claim did not commit")

    clock.advance(100.0)
    return {
        "claim_winners": len(claims),
        "claim_denials": len(denials),
        # SQLite may serialize the second read after the winner commits;
        # PostgreSQL can let both contenders read INTENDED before one loses
        # the conditional UPDATE. Both outcomes mean the same semantic denial.
        "denial_categories": ["execution_already_claimed" for _ in denials],
        "claim_fence": claim.fence,
        "claim_attempt_no": claim.attempt_no,
        "effect": _effect_snapshot(completed),
        "events": _event_trace(storage, effect.effect_id),
        "integrity": _assert_integrity(storage),
    }


def _scenario_committed_completion_and_budget_finalization(
    storage: Storage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = SCENARIO_NAMES[2]
    spec = _spec(seed, scenario, "order-300")
    _admit(storage, spec)
    effect = storage.record_intent(
        spec,
        [BudgetRequest("refund-customer-300", 25.0, 9_000.0, 100.0)],
    ).effect
    _allow(storage, effect)
    claim = storage.claim_execution(effect.effect_id, "completion-worker", ttl=30.0)
    if not isinstance(claim, Claim):
        raise AssertionError(f"Expected execution claim, received {claim!r}")
    if not storage.renew_lease(effect.effect_id, claim.fence, ttl=45.0):
        raise AssertionError("Current owner could not renew its lease")

    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"refund_id": "refund-300", "amount": 25},
            provider_ref="provider-ref-300",
        ),
    )
    if not isinstance(completed, EffectRecord) or completed.state is not EffectState.COMMITTED:
        raise AssertionError("Expected a committed effect")

    # Finalization is idempotent; this second call must not double-consume.
    storage.finalize_budget(effect.effect_id, OutcomeKind.COMMITTED)
    clock.advance(100.0)
    return {
        "claim_fence": claim.fence,
        "claim_attempt_no": claim.attempt_no,
        "effect": _effect_snapshot(completed),
        "events": _event_trace(storage, effect.effect_id),
        "integrity": _assert_integrity(storage),
    }


def _scenario_lease_expiry_and_reconciliation_recovery(
    storage: Storage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = SCENARIO_NAMES[3]
    spec = _spec(seed, scenario, "order-400")
    _admit(storage, spec)
    effect = storage.record_intent(
        spec,
        [BudgetRequest("refund-customer-400", 15.0, 9_000.0, 100.0)],
    ).effect
    _allow(storage, effect)
    first_claim = storage.claim_execution(effect.effect_id, "crashed-worker", ttl=2.0)
    if not isinstance(first_claim, Claim):
        raise AssertionError(f"Expected initial claim, received {first_claim!r}")

    clock.advance(3.0)
    expired = storage.expire_leases(limit=10)
    stale_completion = storage.complete(
        effect.effect_id,
        first_claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "must-not-commit"}),
    )
    if expired != 1 or stale_completion != ClaimDenial("stale_fence_or_state"):
        raise AssertionError("Expired worker was not fenced out")

    reconcile_claim = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=30.0)
    if not isinstance(reconcile_claim, Claim):
        raise AssertionError(f"Expected reconciliation claim, received {reconcile_claim!r}")
    # The settle window is ten seconds; wait past it while retaining the lease.
    clock.advance(11.0)
    resolved = storage.resolve_unknown(
        effect.effect_id,
        reconcile_claim.fence,
        ReconcileResolution(ReconcileKind.NOT_EXECUTED, reason="oracle-confirmed-absent"),
    )
    if not isinstance(resolved, EffectRecord) or resolved.state is not EffectState.INTENDED:
        raise AssertionError("NOT_EXECUTED reconciliation did not restore INTENDED")

    retry_claim = storage.claim_execution(effect.effect_id, "recovery-worker", ttl=30.0)
    if not isinstance(retry_claim, Claim) or retry_claim.attempt_no != 2:
        raise AssertionError("Recovered effect did not create the second attempt")
    committed = storage.complete(
        effect.effect_id,
        retry_claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"refund_id": "refund-400", "amount": 15},
            provider_ref="provider-ref-400",
        ),
    )
    if not isinstance(committed, EffectRecord) or committed.state is not EffectState.COMMITTED:
        raise AssertionError("Recovered execution did not commit")

    clock.advance(100.0)
    return {
        "expired_leases": expired,
        "stale_completion_rejected": stale_completion == ClaimDenial("stale_fence_or_state"),
        "reconcile_fence": reconcile_claim.fence,
        "retry_fence": retry_claim.fence,
        "retry_attempt_no": retry_claim.attempt_no,
        "effect": _effect_snapshot(committed),
        "events": _event_trace(storage, effect.effect_id),
        "integrity": _assert_integrity(storage),
    }


_SCENARIO_RUNNERS = (
    _scenario_intent_idempotency_and_budget_atomicity,
    _scenario_exclusive_claim_and_fenced_completion,
    _scenario_committed_completion_and_budget_finalization,
    _scenario_lease_expiry_and_reconciliation_recovery,
)


def run_backend_suite(storage: Storage, *, seed: int) -> dict[str, dict[str, Any]]:
    """Execute the same fixed-seed reliability scenarios against one backend."""

    clock = getattr(storage, "clock", None)
    if not isinstance(clock, DeterministicClock):
        raise TypeError("Storage must be constructed with this suite's DeterministicClock")
    results: dict[str, dict[str, Any]] = {}
    for name, runner in zip(SCENARIO_NAMES, _SCENARIO_RUNNERS, strict=True):
        try:
            results[name] = runner(storage, clock, seed)
        except Exception as exc:
            raise RuntimeError(f"Differential scenario {name!r} failed: {exc}") from exc
    return results


def _differences(left: Any, right: Any, path: str = "$") -> list[str]:
    if isinstance(left, dict) and isinstance(right, dict):
        paths: list[str] = []
        for key in sorted(set(left) | set(right)):
            if key not in left or key not in right:
                paths.append(f"{path}.{key}: missing on one backend")
            else:
                paths.extend(_differences(left[key], right[key], f"{path}.{key}"))
        return paths
    if isinstance(left, list) and isinstance(right, list):
        paths = []
        if len(left) != len(right):
            paths.append(f"{path}: length {len(left)} != {len(right)}")
        for index, (left_item, right_item) in enumerate(zip(left, right, strict=False)):
            paths.extend(_differences(left_item, right_item, f"{path}[{index}]"))
        return paths
    if left != right:
        return [f"{path}: {left!r} != {right!r}"]
    return []


def compare_backend_results(
    sqlite_results: dict[str, dict[str, Any]],
    postgres_results: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Compare normalized semantic outcomes, excluding elapsed-time metrics."""

    scenario_reports: list[dict[str, Any]] = []
    for name in SCENARIO_NAMES:
        if name not in sqlite_results or name not in postgres_results:
            differences = ["scenario result missing from one backend"]
        else:
            differences = _differences(sqlite_results[name], postgres_results[name])
        scenario_reports.append(
            {
                "scenario": name,
                "status": "PASS" if not differences else "MISMATCH",
                "differences": differences,
            }
        )
    unexpected_sqlite = sorted(set(sqlite_results) - set(SCENARIO_NAMES))
    unexpected_postgres = sorted(set(postgres_results) - set(SCENARIO_NAMES))
    if unexpected_sqlite or unexpected_postgres:
        scenario_reports.append(
            {
                "scenario": "unexpected_scenarios",
                "status": "MISMATCH",
                "differences": [
                    f"unexpected SQLite scenarios: {unexpected_sqlite}",
                    f"unexpected PostgreSQL scenarios: {unexpected_postgres}",
                ],
            }
        )
    passed = sum(item["status"] == "PASS" for item in scenario_reports)
    failed = len(scenario_reports) - passed
    return {
        "scenario_count": len(scenario_reports),
        "passed": passed,
        "failed": failed,
        "all_passed": failed == 0,
        "scenarios": scenario_reports,
    }


def _run_sqlite(database: Path, *, seed: int) -> tuple[dict[str, dict[str, Any]], float]:
    clock = DeterministicClock()
    storage = SQLiteStorage(
        database,
        clock=clock,
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    try:
        storage.initialize()
        started = time.perf_counter()
        results = run_backend_suite(storage, seed=seed)
        elapsed_ms = (time.perf_counter() - started) * 1_000.0
        return results, elapsed_ms
    finally:
        storage.close()


def _run_postgres(dsn: str, *, seed: int) -> tuple[dict[str, dict[str, Any]], float]:
    from plugpull.storage.postgres import PostgresStorage

    clock = DeterministicClock()
    schema = f"plugpull_diff_{uuid4().hex[:16]}"
    storage = PostgresStorage(
        dsn,
        clock=clock,
        settle_window_seconds=10.0,
        max_attempts=3,
        schema=schema,
    )
    try:
        storage.initialize()
        started = time.perf_counter()
        results = run_backend_suite(storage, seed=seed)
        elapsed_ms = (time.perf_counter() - started) * 1_000.0
        return results, elapsed_ms
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_differential(
    *,
    postgres_dsn: str,
    seed: int,
    sqlite_path: Path | None = None,
) -> dict[str, Any]:
    """Run both backends from clean state and return a reproducible report."""

    if not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for a differential result")

    if sqlite_path is None:
        with tempfile.TemporaryDirectory(prefix="plugpull-storage-diff-") as directory:
            database = Path(directory) / "sqlite.sqlite3"
            sqlite_results, sqlite_elapsed = _run_sqlite(database, seed=seed)
    else:
        database = sqlite_path.expanduser().resolve()
        if database.exists():
            raise FileExistsError(
                f"Refusing to reuse SQLite database {database}; choose a fresh path"
            )
        database.parent.mkdir(parents=True, exist_ok=True)
        sqlite_results, sqlite_elapsed = _run_sqlite(database, seed=seed)

    postgres_results, postgres_elapsed = _run_postgres(postgres_dsn, seed=seed)
    comparison = compare_backend_results(sqlite_results, postgres_results)
    return {
        "schema_version": 1,
        "suite": SUITE_NAME,
        "seed": seed,
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
        },
        "timings_ms": {
            "sqlite_total": round(sqlite_elapsed, 3),
            "postgres_total": round(postgres_elapsed, 3),
            "note": "timings are descriptive and are not part of the parity comparison",
        },
        "comparison": comparison,
        "backend_results": {
            "sqlite": sqlite_results,
            "postgres": postgres_results,
        },
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Compare deterministic PlugPull reliability outcomes across SQLite and PostgreSQL."
        )
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"),
        help="PostgreSQL DSN (defaults to PLUGPULL_TEST_POSTGRES_DSN)",
    )
    parser.add_argument(
        "--sqlite-path",
        type=Path,
        help="Optional fresh SQLite DB path; a temporary database is used by default",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=20261229,
        help="Fixed workload seed used to derive deterministic run/effect keys",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-differential-v1/report.json"),
        help="Path for the machine-readable JSON report",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN or pass --postgres-dsn."
        )

    report = run_differential(
        postgres_dsn=args.postgres_dsn,
        seed=args.seed,
        sqlite_path=args.sqlite_path,
    )
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    comparison = report["comparison"]
    print(f"Suite: {report['suite']}")
    print(f"Seed: {report['seed']}")
    for scenario in comparison["scenarios"]:
        print(f"{scenario['status']}: {scenario['scenario']}")
        for difference in scenario["differences"]:
            print(f"  - {difference}")
    print(
        "Parity: "
        f"{comparison['passed']}/{comparison['scenario_count']} passed; "
        f"{comparison['failed']} mismatched"
    )
    print(f"SQLite total: {report['timings_ms']['sqlite_total']:.3f} ms")
    print(f"PostgreSQL total: {report['timings_ms']['postgres_total']:.3f} ms")
    print(f"Report: {output}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":  # pragma: no cover - exercised by module invocation
    raise SystemExit(main())
