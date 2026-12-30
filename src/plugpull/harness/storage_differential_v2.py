"""Cross-backend fault-injection and concurrency matrix for relational storage.

Run with ``python -m plugpull.harness.storage_differential_v2``. The runner
executes identical, seeded cases against isolated SQLite and PostgreSQL schemas.
A PostgreSQL run is mandatory for a differential parity result.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import Barrier, Lock
from typing import Any
from uuid import uuid4

from plugpull.core.clock import Clock
from plugpull.core.errors import BudgetExceeded
from plugpull.core.state_machine import EffectState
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
from plugpull.failpoints import FailpointTriggered, configure_failpoints
from plugpull.storage._relational import RelationalStorage
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-reliability-v2"
WINDOW_START = 9_000.0
BUDGET_LIMIT = 100.0
BUDGET_AMOUNT = 25.0
CONCURRENCY_LEVELS = (2, 4, 8)

FAULT_CASES = (
    "intent_mid_transaction_rollback",
    "intent_after_commit_ack_loss",
    "claim_mid_transaction_rollback",
    "claim_after_commit_ack_loss",
    "complete_mid_transaction_rollback",
    "complete_after_commit_ack_loss",
    "sweeper_mid_transaction_rollback",
    "sweeper_after_commit_ack_loss",
    "reconcile_claim_mid_transaction_rollback",
    "reconcile_claim_after_commit_ack_loss",
    "reconcile_resolve_mid_transaction_rollback",
    "reconcile_resolve_after_commit_ack_loss",
)
CONCURRENCY_CASES = tuple(
    [f"concurrent_execution_claims_{count}" for count in CONCURRENCY_LEVELS]
    + [f"concurrent_completion_and_budget_finalization_{count}" for count in CONCURRENCY_LEVELS]
    + [f"concurrent_budget_reservations_{count}" for count in CONCURRENCY_LEVELS]
)
SCENARIO_NAMES = FAULT_CASES + CONCURRENCY_CASES


class DeterministicClock(Clock):
    """Thread-safe logical clock; each seed/backend pair starts at the same time."""

    def __init__(self, start: float = 10_000.0) -> None:
        self._value = start
        self._lock = Lock()

    def now(self) -> float:
        with self._lock:
            return self._value

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._value += seconds


def _spec(seed: int, scenario: str, name: str) -> EffectSpec:
    run_id = f"plugpull-diff-v2-{seed}-{scenario}"
    tool = "issue_refund"
    return EffectSpec(
        effect_key=f"{run_id}/root/{tool}/{name}",
        run_id=run_id,
        scope_path="root",
        tool=tool,
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=f"key-{name}",
        args_fingerprint="args-v2",
        args_redacted={"order_id": name, "amount": BUDGET_AMOUNT},
    )


def _budget_key(seed: int, scenario: str) -> str:
    return f"refund-customer-v2-{seed}-{scenario}"


def _budget_request(
    key: str, *, amount: float = BUDGET_AMOUNT, limit: float = BUDGET_LIMIT
) -> BudgetRequest:
    return BudgetRequest(key, amount, WINDOW_START, limit)


def _allow(storage: RelationalStorage, effect: EffectRecord) -> None:
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "differential-policy-v2", "fault-matrix"),
    )


def _new_effect(
    storage: RelationalStorage,
    seed: int,
    scenario: str,
    name: str,
    *,
    with_budget: bool = True,
) -> tuple[EffectRecord, str]:
    spec = _spec(seed, scenario, name)
    storage.begin_run(spec.run_id, f"input-{spec.run_id}")
    key = _budget_key(seed, scenario)
    requests = [_budget_request(key)] if with_budget else []
    effect = storage.record_intent(spec, requests).effect
    _allow(storage, effect)
    return effect, key


def _claim(
    storage: RelationalStorage,
    effect: EffectRecord,
    worker: str,
    *,
    ttl: float = 30.0,
) -> Claim:
    result = storage.claim_execution(effect.effect_id, worker, ttl=ttl)
    if not isinstance(result, Claim):
        raise AssertionError(f"Expected execution claim, received {result!r}")
    return result


def _complete(
    storage: RelationalStorage,
    effect: EffectRecord,
    fence: int,
    suffix: str,
) -> EffectRecord:
    result = storage.complete(
        effect.effect_id,
        fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"refund_id": f"refund-{suffix}", "amount": BUDGET_AMOUNT},
            provider_ref=f"provider-ref-{suffix}",
        ),
    )
    if not isinstance(result, EffectRecord) or result.state is not EffectState.COMMITTED:
        raise AssertionError(f"Expected committed effect, received {result!r}")
    return result


def _arm_and_expect(point: str, operation: Callable[[], Any]) -> None:
    """Run exactly one operation with a one-shot RAISE failpoint."""

    configure_failpoints(
        {"failpoints": [{"point": point, "hit": 1, "action": "RAISE", "arg": point}]}
    )
    try:
        try:
            operation()
        except FailpointTriggered as exc:
            if point not in str(exc):
                raise AssertionError(f"Wrong failpoint fired for {point}: {exc}") from exc
            return
        raise AssertionError(f"Expected failpoint {point!r} to interrupt the operation")
    finally:
        configure_failpoints(None)


def _rows(
    storage: RelationalStorage,
    statement: str,
    parameters: tuple[Any, ...],
) -> list[dict[str, Any]]:
    with storage.connection() as connection:
        return [dict(row) for row in connection.execute(statement, parameters).fetchall()]


def _effect_row(
    storage: RelationalStorage,
    effect_id: str,
) -> dict[str, Any] | None:
    rows = _rows(
        storage,
        """SELECT state, version, fence, attempt_count, lease_owner, lease_expires_at,
                  reconcile_owner, reconcile_lease_expires_at, reconcile_attempts,
                  provider_ref, result, error_class, error_detail
           FROM pp_effects WHERE effect_id = ?""",
        (effect_id,),
    )
    if not rows:
        return None
    row = rows[0]
    for key in ("version", "fence", "attempt_count", "reconcile_attempts"):
        row[key] = int(row[key])
    for key in ("lease_expires_at", "reconcile_lease_expires_at"):
        row[key] = None if row[key] is None else float(row[key])
    return row


def _budget_snapshot(
    storage: RelationalStorage,
    effect_id: str,
    key: str,
) -> dict[str, Any]:
    budgets = _rows(
        storage,
        """SELECT window_start, limit_amount, held, consumed
           FROM pp_budgets WHERE budget_key = ? ORDER BY window_start""",
        (key,),
    )
    holds = _rows(
        storage,
        """SELECT amount, status FROM pp_budget_holds
           WHERE effect_id = ? AND budget_key = ? ORDER BY status""",
        (effect_id, key),
    )
    return {
        "budgets": [
            {
                "window_start": float(row["window_start"]),
                "limit_amount": float(row["limit_amount"]),
                "held": float(row["held"]),
                "consumed": float(row["consumed"]),
            }
            for row in budgets
        ],
        "holds": [{"amount": float(row["amount"]), "status": str(row["status"])} for row in holds],
    }


def _snapshot(
    storage: RelationalStorage,
    effect_id: str,
    key: str,
) -> dict[str, Any]:
    attempts = _rows(
        storage,
        """SELECT attempt_no, fence, started_at, ended_at, outcome,
                  provider_request_id, error_detail
           FROM pp_attempts WHERE effect_id = ? ORDER BY attempt_no""",
        (effect_id,),
    )
    normalized_attempts = [
        {
            "attempt_no": int(row["attempt_no"]),
            "fence": int(row["fence"]),
            "started_at": float(row["started_at"]),
            "ended_at": None if row["ended_at"] is None else float(row["ended_at"]),
            "outcome": row["outcome"],
            "provider_request_id": row["provider_request_id"],
            "error_detail": row["error_detail"],
        }
        for row in attempts
    ]
    events = storage.events_for_effect(effect_id)
    normalized_events = [
        {
            "timestamp_unix": float(event["timestamp_unix"]),
            "type": str(event["type"]),
            "from_state": event["from_state"],
            "to_state": event["to_state"],
            "fence": event["fence"],
            # Worker identity is an execution detail; the existence of an actor is semantic.
            "has_worker": event["worker_id"] is not None,
            "payload": event["payload"],
        }
        for event in events
    ]
    integrity = storage.verify_integrity()
    return {
        "effect": _effect_row(storage, effect_id),
        "attempts": normalized_attempts,
        "budget": _budget_snapshot(storage, effect_id, key),
        "events": normalized_events,
        "integrity": {"ok": integrity.ok, "violations": list(integrity.violations)},
    }


def _assert_integrity(snapshot: dict[str, Any]) -> None:
    if not snapshot["integrity"]["ok"]:
        raise AssertionError(f"Storage integrity violations: {snapshot['integrity']['violations']}")


def _prepare_unknown(
    storage: RelationalStorage,
    clock: DeterministicClock,
    seed: int,
    scenario: str,
) -> tuple[EffectRecord, str, Claim]:
    effect, key = _new_effect(storage, seed, scenario, "order-reconcile")
    first_claim = _claim(storage, effect, "crashed-worker", ttl=2.0)
    clock.advance(3.0)
    expired = storage.expire_leases(limit=1)
    if expired != 1:
        raise AssertionError(f"Expected one expired lease, received {expired}")
    return effect, key, first_claim


def _finish_unknown(
    storage: RelationalStorage,
    clock: DeterministicClock,
    effect: EffectRecord,
    *,
    reconcile_fence: int | None = None,
    worker: str = "reconciler-retry",
    suffix: str = "recovered",
) -> None:
    if reconcile_fence is None:
        claim = storage.claim_reconcile(effect.effect_id, worker, ttl=60.0)
        if not isinstance(claim, Claim):
            raise AssertionError(f"Expected reconciliation claim, received {claim!r}")
        reconcile_fence = claim.fence
    # Settle window is 10 seconds, while the reconciliation lease remains live for 60.
    clock.advance(11.0)
    resolved = storage.resolve_unknown(
        effect.effect_id,
        reconcile_fence,
        ReconcileResolution(ReconcileKind.NOT_EXECUTED, reason="oracle-confirmed-absent"),
    )
    if not isinstance(resolved, EffectRecord) or resolved.state is not EffectState.INTENDED:
        raise AssertionError(f"Expected NOT_EXECUTED resolution, received {resolved!r}")
    retry = _claim(storage, effect, "recovery-worker", ttl=30.0)
    if retry.attempt_no != 2:
        raise AssertionError(f"Expected second execution attempt, received {retry.attempt_no}")
    _complete(storage, effect, retry.fence, suffix)


def _rollback_intent(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "intent_mid_transaction_rollback"
    spec = _spec(seed, scenario, "order-intent")
    key = _budget_key(seed, scenario)
    storage.begin_run(spec.run_id, f"input-{spec.run_id}")
    _arm_and_expect("intent.mid_txn", lambda: storage.record_intent(spec, [_budget_request(key)]))
    effect_rows = _rows(
        storage, "SELECT effect_id FROM pp_effects WHERE effect_key = ?", (spec.effect_key,)
    )
    event_rows = _rows(
        storage,
        "SELECT event_id FROM pp_events WHERE run_id = ? AND effect_id IS NOT NULL",
        (spec.run_id,),
    )
    budget_rows = _rows(storage, "SELECT budget_key FROM pp_budgets WHERE budget_key = ?", (key,))
    hold_rows = _rows(storage, "SELECT effect_id FROM pp_budget_holds WHERE budget_key = ?", (key,))
    rollback_verified = not effect_rows and not event_rows and not budget_rows and not hold_rows
    if not rollback_verified:
        raise AssertionError("Intent mid-transaction failure left partial state behind")
    result = storage.record_intent(spec, [_budget_request(key)])
    _allow(storage, result.effect)
    claim = _claim(storage, result.effect, "intent-retry-worker")
    _complete(storage, result.effect, claim.fence, "intent-retry")
    final = _snapshot(storage, result.effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": rollback_verified, "recovered": True, "snapshot": final}


def _after_commit_intent(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "intent_after_commit_ack_loss"
    spec = _spec(seed, scenario, "order-intent")
    key = _budget_key(seed, scenario)
    storage.begin_run(spec.run_id, f"input-{spec.run_id}")
    _arm_and_expect(
        "intent.after_commit", lambda: storage.record_intent(spec, [_budget_request(key)])
    )
    existing = _rows(
        storage, "SELECT effect_id FROM pp_effects WHERE effect_key = ?", (spec.effect_key,)
    )
    if len(existing) != 1:
        raise AssertionError("Intent after-commit acknowledgement loss did not persist the effect")
    effect_id = str(existing[0]["effect_id"])
    duplicate = storage.record_intent(spec, [_budget_request(key)])
    if duplicate.created or duplicate.effect.effect_id != effect_id:
        raise AssertionError("Retry after intent acknowledgement loss was not idempotent")
    _allow(storage, duplicate.effect)
    claim = _claim(storage, duplicate.effect, "intent-ack-recovery")
    _complete(storage, duplicate.effect, claim.fence, "intent-ack")
    final = _snapshot(storage, effect_id, key)
    _assert_integrity(final)
    return {"commit_survived_lost_ack": True, "retry_was_idempotent": True, "snapshot": final}


def _rollback_claim(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "claim_mid_transaction_rollback"
    effect, key = _new_effect(storage, seed, scenario, "order-claim")
    _arm_and_expect(
        "claim.mid_txn",
        lambda: storage.claim_execution(effect.effect_id, "claim-worker", ttl=30.0),
    )
    before_retry = _effect_row(storage, effect.effect_id)
    attempt_rows = _rows(
        storage, "SELECT attempt_no FROM pp_attempts WHERE effect_id = ?", (effect.effect_id,)
    )
    claim_events = _rows(
        storage,
        "SELECT event_id FROM pp_events WHERE effect_id = ? AND type = 'EXECUTION_CLAIMED'",
        (effect.effect_id,),
    )
    rollback_verified = (
        before_retry is not None
        and before_retry["state"] == "INTENDED"
        and before_retry["fence"] == 0
        and before_retry["attempt_count"] == 0
        and not attempt_rows
        and not claim_events
    )
    if not rollback_verified:
        raise AssertionError("Claim mid-transaction failure left partial claim state behind")
    retry = _claim(storage, effect, "claim-retry-worker")
    _complete(storage, effect, retry.fence, "claim-retry")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": True, "recovered": True, "snapshot": final}


def _after_commit_claim(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "claim_after_commit_ack_loss"
    effect, key = _new_effect(storage, seed, scenario, "order-claim")
    _arm_and_expect(
        "claim.after_commit",
        lambda: storage.claim_execution(effect.effect_id, "claim-worker", ttl=30.0),
    )
    persisted = _effect_row(storage, effect.effect_id)
    if persisted is None or persisted["state"] != "EXECUTING" or persisted["attempt_count"] != 1:
        raise AssertionError("Claim after-commit acknowledgement loss did not persist the claim")
    _complete(storage, effect, persisted["fence"], "claim-ack")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {
        "commit_survived_lost_ack": True,
        "recovered_fence": persisted["fence"],
        "snapshot": final,
    }


def _rollback_complete(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "complete_mid_transaction_rollback"
    effect, key = _new_effect(storage, seed, scenario, "order-complete")
    claim = _claim(storage, effect, "completion-worker")
    outcome = ExecutionOutcome(
        OutcomeKind.COMMITTED, {"refund_id": "rollback"}, provider_ref="rollback-ref"
    )
    _arm_and_expect(
        "complete.mid_txn",
        lambda: storage.complete(effect.effect_id, claim.fence, outcome),
    )
    observed = _snapshot(storage, effect.effect_id, key)
    current = observed["effect"]
    attempt = observed["attempts"][0]
    rollback_verified = (
        current is not None
        and current["state"] == "EXECUTING"
        and current["provider_ref"] is None
        and attempt["ended_at"] is None
        and attempt["outcome"] is None
        and observed["budget"]["budgets"][0]["held"] == BUDGET_AMOUNT
        and observed["budget"]["budgets"][0]["consumed"] == 0.0
        and "EXECUTION_COMMITTED" not in [event["type"] for event in observed["events"]]
        and "BUDGET_CONSUMED" not in [event["type"] for event in observed["events"]]
    )
    if not rollback_verified:
        raise AssertionError("Completion mid-transaction failure left partial state behind")
    _complete(storage, effect, claim.fence, "complete-retry")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": True, "recovered": True, "snapshot": final}


def _after_commit_complete(storage: RelationalStorage, seed: int) -> dict[str, Any]:
    scenario = "complete_after_commit_ack_loss"
    effect, key = _new_effect(storage, seed, scenario, "order-complete")
    claim = _claim(storage, effect, "completion-worker")
    outcome = ExecutionOutcome(
        OutcomeKind.COMMITTED,
        {"refund_id": "committed"},
        provider_ref="committed-ref",
    )
    _arm_and_expect(
        "complete.after_commit",
        lambda: storage.complete(effect.effect_id, claim.fence, outcome),
    )
    persisted = _effect_row(storage, effect.effect_id)
    if persisted is None or persisted["state"] != "COMMITTED":
        raise AssertionError("Completion after-commit acknowledgement loss did not persist")
    storage.finalize_budget(effect.effect_id, OutcomeKind.COMMITTED)
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    if final["budget"]["budgets"][0]["consumed"] != BUDGET_AMOUNT:
        raise AssertionError("Committed completion did not consume the budget exactly once")
    return {
        "commit_survived_lost_ack": True,
        "budget_finalization_idempotent": True,
        "snapshot": final,
    }


def _rollback_sweeper(
    storage: RelationalStorage,
    clock: DeterministicClock,
    seed: int,
) -> dict[str, Any]:
    scenario = "sweeper_mid_transaction_rollback"
    effect, key = _new_effect(storage, seed, scenario, "order-sweeper")
    first = _claim(storage, effect, "expiring-worker", ttl=2.0)
    clock.advance(3.0)
    _arm_and_expect("sweeper.mid_expire", lambda: storage.expire_leases(limit=1))
    current = _effect_row(storage, effect.effect_id)
    attempt = _rows(
        storage,
        "SELECT ended_at, outcome FROM pp_attempts WHERE effect_id = ? AND fence = ?",
        (effect.effect_id, first.fence),
    )[0]
    expired_events = _rows(
        storage,
        "SELECT event_id FROM pp_events WHERE effect_id = ? AND type = 'LEASE_EXPIRED'",
        (effect.effect_id,),
    )
    rollback_verified = (
        current is not None
        and current["state"] == "EXECUTING"
        and current["fence"] == first.fence
        and attempt["ended_at"] is None
        and attempt["outcome"] is None
        and not expired_events
    )
    if not rollback_verified:
        raise AssertionError("Sweeper mid-transaction failure left partial expiry state behind")
    if storage.expire_leases(limit=1) != 1:
        raise AssertionError("Sweeper retry did not expire the lease")
    _finish_unknown(storage, clock, effect, suffix="sweeper-retry")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": True, "recovered": True, "snapshot": final}


def _after_commit_sweeper(
    storage: RelationalStorage,
    clock: DeterministicClock,
    seed: int,
) -> dict[str, Any]:
    scenario = "sweeper_after_commit_ack_loss"
    effect, key = _new_effect(storage, seed, scenario, "order-sweeper")
    _claim(storage, effect, "expiring-worker", ttl=2.0)
    clock.advance(3.0)
    _arm_and_expect("sweeper.after_expire", lambda: storage.expire_leases(limit=1))
    persisted = _effect_row(storage, effect.effect_id)
    if persisted is None or persisted["state"] != "UNKNOWN":
        raise AssertionError("Sweeper after-commit acknowledgement loss did not persist expiry")
    _finish_unknown(storage, clock, effect, suffix="sweeper-ack")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"commit_survived_lost_ack": True, "snapshot": final}


def _rollback_reconcile_claim(
    storage: RelationalStorage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = "reconcile_claim_mid_transaction_rollback"
    effect, key, _ = _prepare_unknown(storage, clock, seed, scenario)
    before = _effect_row(storage, effect.effect_id)
    assert before is not None
    _arm_and_expect(
        "reconcile.mid_claim",
        lambda: storage.claim_reconcile(effect.effect_id, "reconcile-worker", ttl=60.0),
    )
    current = _effect_row(storage, effect.effect_id)
    claimed_events = _rows(
        storage,
        "SELECT event_id FROM pp_events WHERE effect_id = ? AND type = 'RECONCILE_CLAIMED'",
        (effect.effect_id,),
    )
    rollback_verified = (
        current is not None
        and current["state"] == "UNKNOWN"
        and current["fence"] == before["fence"]
        and current["reconcile_attempts"] == 0
        and current["reconcile_owner"] is None
        and not claimed_events
    )
    if not rollback_verified:
        raise AssertionError("Reconciliation claim rollback left partial lease state behind")
    _finish_unknown(storage, clock, effect, suffix="reconcile-claim-retry")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": True, "recovered": True, "snapshot": final}


def _after_commit_reconcile_claim(
    storage: RelationalStorage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = "reconcile_claim_after_commit_ack_loss"
    effect, key, _ = _prepare_unknown(storage, clock, seed, scenario)
    _arm_and_expect(
        "reconcile.after_claim",
        lambda: storage.claim_reconcile(effect.effect_id, "reconcile-worker", ttl=60.0),
    )
    persisted = _effect_row(storage, effect.effect_id)
    if (
        persisted is None
        or persisted["state"] != "UNKNOWN"
        or persisted["reconcile_owner"] != "reconcile-worker"
        or persisted["reconcile_attempts"] != 1
    ):
        raise AssertionError("Reconciliation claim did not survive lost acknowledgement")
    _finish_unknown(
        storage, clock, effect, reconcile_fence=persisted["fence"], suffix="reconcile-claim-ack"
    )
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {
        "commit_survived_lost_ack": True,
        "recovered_fence": persisted["fence"],
        "snapshot": final,
    }


def _rollback_reconcile_resolve(
    storage: RelationalStorage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = "reconcile_resolve_mid_transaction_rollback"
    effect, key, _ = _prepare_unknown(storage, clock, seed, scenario)
    claim = storage.claim_reconcile(effect.effect_id, "reconcile-worker", ttl=60.0)
    if not isinstance(claim, Claim):
        raise AssertionError(f"Expected reconciliation claim, received {claim!r}")
    clock.advance(11.0)
    _arm_and_expect(
        "reconcile.mid_resolve",
        lambda: storage.resolve_unknown(
            effect.effect_id,
            claim.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED, reason="oracle-confirmed-absent"),
        ),
    )
    current = _effect_row(storage, effect.effect_id)
    resolve_events = _rows(
        storage,
        "SELECT event_id FROM pp_events WHERE effect_id = ? AND type = 'RECONCILE_NOT_EXECUTED'",
        (effect.effect_id,),
    )
    rollback_verified = (
        current is not None
        and current["state"] == "UNKNOWN"
        and current["fence"] == claim.fence
        and current["reconcile_owner"] == "reconcile-worker"
        and not resolve_events
    )
    if not rollback_verified:
        raise AssertionError("Reconciliation resolution rollback left partial state behind")
    resolved = storage.resolve_unknown(
        effect.effect_id,
        claim.fence,
        ReconcileResolution(ReconcileKind.NOT_EXECUTED, reason="oracle-confirmed-absent"),
    )
    if not isinstance(resolved, EffectRecord) or resolved.state is not EffectState.INTENDED:
        raise AssertionError("Resolution retry did not restore INTENDED")
    retry = _claim(storage, effect, "recovery-worker")
    _complete(storage, effect, retry.fence, "reconcile-resolve-retry")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"rollback_verified": True, "recovered": True, "snapshot": final}


def _after_commit_reconcile_resolve(
    storage: RelationalStorage, clock: DeterministicClock, seed: int
) -> dict[str, Any]:
    scenario = "reconcile_resolve_after_commit_ack_loss"
    effect, key, _ = _prepare_unknown(storage, clock, seed, scenario)
    claim = storage.claim_reconcile(effect.effect_id, "reconcile-worker", ttl=60.0)
    if not isinstance(claim, Claim):
        raise AssertionError(f"Expected reconciliation claim, received {claim!r}")
    clock.advance(11.0)
    _arm_and_expect(
        "reconcile.after_resolve",
        lambda: storage.resolve_unknown(
            effect.effect_id,
            claim.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED, reason="oracle-confirmed-absent"),
        ),
    )
    persisted = _effect_row(storage, effect.effect_id)
    if (
        persisted is None
        or persisted["state"] != "INTENDED"
        or persisted["reconcile_owner"] is not None
    ):
        raise AssertionError("Resolution after-commit acknowledgement loss did not persist")
    retry = _claim(storage, effect, "recovery-worker")
    _complete(storage, effect, retry.fence, "reconcile-resolve-ack")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {"commit_survived_lost_ack": True, "snapshot": final}


def _concurrent_claims(storage: RelationalStorage, seed: int, count: int) -> dict[str, Any]:
    scenario = f"concurrent_execution_claims_{count}"
    effect, key = _new_effect(storage, seed, scenario, "shared-order")
    barrier = Barrier(count)

    def compete(index: int) -> Claim | ClaimDenial:
        barrier.wait(timeout=10.0)
        return storage.claim_execution(effect.effect_id, f"claimant-{index}", ttl=30.0)

    with ThreadPoolExecutor(max_workers=count) as pool:
        results = list(pool.map(compete, range(count)))
    winners = [item for item in results if isinstance(item, Claim)]
    denials = [item for item in results if isinstance(item, ClaimDenial)]
    if len(winners) != 1 or len(denials) != count - 1:
        raise AssertionError(f"Expected one claim winner from {count} contenders: {results!r}")
    _complete(storage, effect, winners[0].fence, f"claims-{count}")
    final = _snapshot(storage, effect.effect_id, key)
    _assert_integrity(final)
    return {
        "worker_count": count,
        "claim_winners": len(winners),
        "claim_denials": len(denials),
        "effect_state": final["effect"]["state"],
        "attempt_count": len(final["attempts"]),
        "claim_event_count": sum(event["type"] == "EXECUTION_CLAIMED" for event in final["events"]),
        "integrity": final["integrity"],
    }


def _concurrent_completion_and_budget_finalization(
    storage: RelationalStorage, seed: int, count: int
) -> dict[str, Any]:
    scenario = f"concurrent_completion_and_budget_finalization_{count}"
    effect, key = _new_effect(storage, seed, scenario, "shared-order")
    claim = _claim(storage, effect, "completion-owner")
    barrier = Barrier(count)
    outcome = ExecutionOutcome(
        OutcomeKind.COMMITTED,
        {"refund_id": f"refund-completion-{count}", "amount": BUDGET_AMOUNT},
        provider_ref=f"provider-completion-{count}",
    )

    def compete() -> EffectRecord | ClaimDenial:
        barrier.wait(timeout=30.0)
        return storage.complete(effect.effect_id, claim.fence, outcome)

    with ThreadPoolExecutor(max_workers=count) as pool:
        results = list(pool.map(lambda _index: compete(), range(count)))
    winners = [
        item
        for item in results
        if isinstance(item, EffectRecord) and item.state is EffectState.COMMITTED
    ]
    denials = [item for item in results if isinstance(item, ClaimDenial)]
    if len(winners) != 1 or len(denials) != count - 1:
        raise AssertionError(f"Expected one completion winner from {count} contenders: {results!r}")

    final = _snapshot(storage, effect.effect_id, key)
    committed_events = sum(event["type"] == "EXECUTION_COMMITTED" for event in final["events"])
    budget_events = sum(event["type"] == "BUDGET_CONSUMED" for event in final["events"])
    budget = final["budget"]["budgets"]
    if (
        final["effect"] is None
        or final["effect"]["state"] != "COMMITTED"
        or committed_events != 1
        or budget_events != 1
        or len(budget) != 1
        or budget[0]["held"] != 0.0
        or budget[0]["consumed"] != BUDGET_AMOUNT
    ):
        raise AssertionError("Concurrent completion did not finalize the effect and budget once")
    _assert_integrity(final)
    return {
        "worker_count": count,
        "completion_winners": len(winners),
        "completion_denials": len(denials),
        "effect_state": final["effect"]["state"],
        "committed_event_count": committed_events,
        "budget_consumed_event_count": budget_events,
        "budget": budget[0],
        "integrity": final["integrity"],
    }


def _concurrent_budget_reservations(
    storage: RelationalStorage,
    seed: int,
    count: int,
) -> dict[str, Any]:
    scenario = f"concurrent_budget_reservations_{count}"
    key = _budget_key(seed, scenario)
    specs = [_spec(seed, scenario, f"order-{index:02d}") for index in range(count)]
    for spec in specs:
        storage.begin_run(spec.run_id, f"input-{spec.run_id}")
    barrier = Barrier(count)

    def reserve(spec: EffectSpec) -> bool:
        barrier.wait(timeout=10.0)
        try:
            storage.record_intent(spec, [_budget_request(key, amount=30.0, limit=90.0)])
            return True
        except BudgetExceeded:
            return False

    with ThreadPoolExecutor(max_workers=count) as pool:
        outcomes = list(pool.map(reserve, specs))
    reserved = sum(outcomes)
    denied = count - reserved
    expected_reserved = min(count, 3)
    if reserved != expected_reserved:
        raise AssertionError(
            f"Expected {expected_reserved} reservations at worker count {count}, "
            f"received {reserved}"
        )
    budget_rows = _rows(
        storage,
        "SELECT held, consumed, limit_amount FROM pp_budgets WHERE budget_key = ?",
        (key,),
    )
    holds = _rows(
        storage,
        "SELECT status, amount FROM pp_budget_holds WHERE budget_key = ? ORDER BY status, amount",
        (key,),
    )
    integrity = storage.verify_integrity()
    if len(budget_rows) != 1 or abs(float(budget_rows[0]["held"]) - reserved * 30.0) > 1e-9:
        raise AssertionError("Concurrent budget reservation aggregate is inconsistent")
    if float(budget_rows[0]["consumed"]) != 0.0 or len(holds) != reserved:
        raise AssertionError("Concurrent budget holds do not match successful reservations")
    if not integrity.ok:
        raise AssertionError(
            f"Integrity failures after concurrent reservations: {integrity.violations}"
        )
    return {
        "worker_count": count,
        "reserved": reserved,
        "denied": denied,
        "budget": {
            "held": float(budget_rows[0]["held"]),
            "consumed": float(budget_rows[0]["consumed"]),
            "limit_amount": float(budget_rows[0]["limit_amount"]),
        },
        "hold_count": len(holds),
        "held_count": sum(row["status"] == "HELD" for row in holds),
        "integrity": {"ok": integrity.ok, "violations": list(integrity.violations)},
    }


def run_backend_suite(storage: RelationalStorage, *, seed: int) -> dict[str, dict[str, Any]]:
    """Run the 18-case fault and concurrency matrix against one backend."""

    clock = getattr(storage, "clock", None)
    if not isinstance(clock, DeterministicClock):
        raise TypeError("Storage must be constructed with this suite's DeterministicClock")
    runners: dict[str, Callable[[], dict[str, Any]]] = {
        "intent_mid_transaction_rollback": lambda: _rollback_intent(storage, seed),
        "intent_after_commit_ack_loss": lambda: _after_commit_intent(storage, seed),
        "claim_mid_transaction_rollback": lambda: _rollback_claim(storage, seed),
        "claim_after_commit_ack_loss": lambda: _after_commit_claim(storage, seed),
        "complete_mid_transaction_rollback": lambda: _rollback_complete(storage, seed),
        "complete_after_commit_ack_loss": lambda: _after_commit_complete(storage, seed),
        "sweeper_mid_transaction_rollback": lambda: _rollback_sweeper(storage, clock, seed),
        "sweeper_after_commit_ack_loss": lambda: _after_commit_sweeper(storage, clock, seed),
        "reconcile_claim_mid_transaction_rollback": lambda: _rollback_reconcile_claim(
            storage, clock, seed
        ),
        "reconcile_claim_after_commit_ack_loss": lambda: _after_commit_reconcile_claim(
            storage, clock, seed
        ),
        "reconcile_resolve_mid_transaction_rollback": lambda: _rollback_reconcile_resolve(
            storage, clock, seed
        ),
        "reconcile_resolve_after_commit_ack_loss": lambda: _after_commit_reconcile_resolve(
            storage, clock, seed
        ),
    }
    for count in CONCURRENCY_LEVELS:
        runners[f"concurrent_execution_claims_{count}"] = partial(
            _concurrent_claims, storage, seed, count
        )
        runners[f"concurrent_completion_and_budget_finalization_{count}"] = partial(
            _concurrent_completion_and_budget_finalization, storage, seed, count
        )
        runners[f"concurrent_budget_reservations_{count}"] = partial(
            _concurrent_budget_reservations, storage, seed, count
        )

    results: dict[str, dict[str, Any]] = {}
    for name in SCENARIO_NAMES:
        try:
            results[name] = runners[name]()
        except Exception as exc:
            results[name] = {
                "execution_error": {
                    "type": type(exc).__name__,
                    "message": str(exc),
                }
            }
        finally:
            configure_failpoints(None)
    if set(results) != set(SCENARIO_NAMES):
        raise AssertionError("Differential V2 runner did not produce the complete scenario matrix")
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
        list_paths: list[str] = []
        if len(left) != len(right):
            list_paths.append(f"{path}: length {len(left)} != {len(right)}")
        for index, (left_item, right_item) in enumerate(zip(left, right, strict=False)):
            list_paths.extend(_differences(left_item, right_item, f"{path}[{index}]"))
        return list_paths
    if left != right:
        return [f"{path}: {left!r} != {right!r}"]
    return []


def compare_backend_results(
    sqlite_results: dict[str, dict[str, Any]],
    postgres_results: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    reports: list[dict[str, Any]] = []
    for name in SCENARIO_NAMES:
        if name not in sqlite_results or name not in postgres_results:
            differences = ["scenario result missing from one backend"]
            status = "MISMATCH"
        else:
            sqlite_error = sqlite_results[name].get("execution_error")
            postgres_error = postgres_results[name].get("execution_error")
            if sqlite_error is not None or postgres_error is not None:
                differences = []
                if sqlite_error is not None:
                    differences.append(f"SQLite execution error: {sqlite_error}")
                if postgres_error is not None:
                    differences.append(f"PostgreSQL execution error: {postgres_error}")
                status = "ERROR"
            else:
                differences = _differences(sqlite_results[name], postgres_results[name])
                status = "PASS" if not differences else "MISMATCH"
        reports.append(
            {
                "scenario": name,
                "status": status,
                "differences": differences,
            }
        )
    unexpected_sqlite = sorted(set(sqlite_results) - set(SCENARIO_NAMES))
    unexpected_postgres = sorted(set(postgres_results) - set(SCENARIO_NAMES))
    if unexpected_sqlite or unexpected_postgres:
        reports.append(
            {
                "scenario": "unexpected_scenarios",
                "status": "MISMATCH",
                "differences": [
                    f"unexpected SQLite scenarios: {unexpected_sqlite}",
                    f"unexpected PostgreSQL scenarios: {unexpected_postgres}",
                ],
            }
        )
    passed = sum(report["status"] == "PASS" for report in reports)
    failed = len(reports) - passed
    return {
        "scenario_count": len(reports),
        "passed": passed,
        "failed": failed,
        "all_passed": failed == 0,
        "scenarios": reports,
    }


def _percentile(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    index = max(0, min(len(ordered) - 1, int((percentile / 100.0) * len(ordered) + 0.999999) - 1))
    return round(ordered[index], 3)


def _run_sqlite_seed(database: Path, seed: int) -> tuple[dict[str, dict[str, Any]], float]:
    clock = DeterministicClock()
    storage = SQLiteStorage(database, clock=clock, settle_window_seconds=10.0, max_attempts=3)
    try:
        storage.initialize()
        started = time.perf_counter()
        results = run_backend_suite(storage, seed=seed)
        return results, (time.perf_counter() - started) * 1_000.0
    finally:
        storage.close()


def _run_postgres_seed(dsn: str, seed: int) -> tuple[dict[str, dict[str, Any]], float]:
    from plugpull.storage.postgres import PostgresStorage

    clock = DeterministicClock()
    schema = f"plugpull_diffv2_{uuid4().hex[:16]}"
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
        return results, (time.perf_counter() - started) * 1_000.0
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_differential_v2(
    *,
    postgres_dsn: str,
    seed: int = 20261229,
    repetitions: int = 3,
) -> dict[str, Any]:
    """Run repeated seeded matrices on isolated SQLite files and PostgreSQL schemas."""

    if not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for a differential result")
    if (
        isinstance(repetitions, bool)
        or not isinstance(repetitions, int)
        or not 1 <= repetitions <= 100
    ):
        raise ValueError("repetitions must be between 1 and 100")
    seeds = [seed + index for index in range(repetitions)]
    sqlite_results: dict[str, dict[str, dict[str, Any]]] = {}
    postgres_results: dict[str, dict[str, dict[str, Any]]] = {}
    sqlite_times: list[float] = []
    postgres_times: list[float] = []
    comparisons: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="plugpull-storage-diff-v2-") as directory:
        root = Path(directory)
        for current_seed in seeds:
            sqlite_path = root / f"sqlite-{current_seed}.db"
            sqlite_run, sqlite_elapsed = _run_sqlite_seed(sqlite_path, current_seed)
            postgres_run, postgres_elapsed = _run_postgres_seed(postgres_dsn, current_seed)
            key = str(current_seed)
            sqlite_results[key] = sqlite_run
            postgres_results[key] = postgres_run
            sqlite_times.append(sqlite_elapsed)
            postgres_times.append(postgres_elapsed)
            comparison = compare_backend_results(sqlite_run, postgres_run)
            comparisons.append({"seed": current_seed, **comparison})

    scenario_reports = [
        {
            "scenario": f"seed-{item['seed']}:{scenario['scenario']}",
            "status": scenario["status"],
            "differences": scenario["differences"],
        }
        for item in comparisons
        for scenario in item["scenarios"]
    ]
    passed = sum(item["status"] == "PASS" for item in scenario_reports)
    failed = len(scenario_reports) - passed
    return {
        "schema_version": 1,
        "suite": SUITE_NAME,
        "seed": seed,
        "repetitions": repetitions,
        "seeds": seeds,
        "environment": {"platform": platform.platform(), "python": platform.python_version()},
        "timings_ms": {
            "sqlite_per_repetition": [round(value, 3) for value in sqlite_times],
            "postgres_per_repetition": [round(value, 3) for value in postgres_times],
            "sqlite_median": round(statistics.median(sqlite_times), 3),
            "postgres_median": round(statistics.median(postgres_times), 3),
            "sqlite_p95": _percentile(sqlite_times, 95.0),
            "postgres_p95": _percentile(postgres_times, 95.0),
            "note": "timings are descriptive; semantic parity is evaluated separately",
        },
        "comparison": {
            "scenario_count": len(scenario_reports),
            "passed": passed,
            "failed": failed,
            "all_passed": failed == 0,
            "scenarios": scenario_reports,
            "per_seed": comparisons,
        },
        "backend_results": {"sqlite": sqlite_results, "postgres": postgres_results},
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Compare SQLite and PostgreSQL under the same fault and concurrency matrix."
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"),
        help="PostgreSQL DSN (defaults to PLUGPULL_TEST_POSTGRES_DSN)",
    )
    parser.add_argument("--seed", type=int, default=20261229, help="First deterministic seed")
    parser.add_argument(
        "--repetitions", type=int, default=3, help="Number of consecutive seeds to execute (1-100)"
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-differential-v2/report.json"),
        help="Path for the machine-readable JSON report",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN or pass --postgres-dsn."
        )
    report = run_differential_v2(
        postgres_dsn=args.postgres_dsn,
        seed=args.seed,
        repetitions=args.repetitions,
    )
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    comparison = report["comparison"]
    print(f"Suite: {report['suite']}")
    print(f"Seeds: {', '.join(str(value) for value in report['seeds'])}")
    for scenario in comparison["scenarios"]:
        print(f"{scenario['status']}: {scenario['scenario']}")
        for difference in scenario["differences"]:
            print(f"  - {difference}")
    print(
        f"Parity: {comparison['passed']}/{comparison['scenario_count']} passed; "
        f"{comparison['failed']} mismatched"
    )
    print(f"SQLite median: {report['timings_ms']['sqlite_median']:.3f} ms")
    print(f"PostgreSQL median: {report['timings_ms']['postgres_median']:.3f} ms")
    print(f"Report: {output}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
