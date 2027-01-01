"""Backend-neutral conformance tests for the Storage protocol.

The fixture in conftest.py selects the backend. A future backend should run this
same suite by replacing only that fixture, not by changing these assertions.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from plugpull.core.errors import ArgsConflict, BudgetExceeded, InvalidState
from plugpull.core.state_machine import EffectState
from plugpull.core.storage import Storage
from plugpull.core.types import (
    ApprovalStatus,
    BudgetRequest,
    Claim,
    ClaimDenial,
    ContractClass,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
    ReconcileKind,
    ReconcileResolution,
)


def make_spec(
    *,
    key: str = "contract-run/root/refund/order-1",
    fingerprint: str = "args-1",
    contract: ContractClass = ContractClass.IDEMPOTENT_KEYED,
) -> EffectSpec:
    return EffectSpec(
        effect_key=key,
        run_id="contract-run",
        scope_path="root",
        tool="issue_refund",
        tool_version="1",
        contract_class=contract,
        key_material_hash="business-key-hash",
        args_fingerprint=fingerprint,
        args_redacted={"order_id": "order-1", "amount": 50},
    )


def admit(storage: Storage) -> None:
    storage.begin_run("contract-run", "input-fingerprint")


def create_allowed(storage: Storage, spec: EffectSpec | None = None):
    admit(storage)
    effect = storage.record_intent(spec or make_spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"),
    )
    return effect


def test_run_admission_is_idempotent(storage_and_clock) -> None:
    storage, _ = storage_and_clock

    first = storage.begin_run("contract-run", "input-a")
    second = storage.begin_run("contract-run", "input-b")

    assert first == second
    assert first.input_fingerprint == "input-a"


def test_intent_is_idempotent_and_rejects_argument_conflicts(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)

    first = storage.record_intent(make_spec())
    duplicate = storage.record_intent(make_spec())

    assert first.created is True
    assert duplicate.created is False
    assert duplicate.effect.effect_id == first.effect.effect_id
    with pytest.raises(ArgsConflict):
        storage.record_intent(make_spec(fingerprint="different-args"))


def test_policy_decision_is_first_wins(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)
    effect = storage.record_intent(make_spec()).effect
    allowed = PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1")
    denied = PolicyDecision(PolicyDecisionKind.DENY, "policy-v2", "later change")

    assert storage.record_policy_decision(effect.effect_id, allowed) == allowed
    assert storage.record_policy_decision(effect.effect_id, denied) == allowed


def test_policy_denial_prevents_claim(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)
    effect = storage.record_intent(make_spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.DENY, "policy-v1", "denied"),
    )

    assert storage.claim_execution(effect.effect_id, "worker", ttl=10) == ClaimDenial(
        "effect_not_intended:DENIED"
    )


def test_execution_claim_is_exclusive_under_concurrency(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    effect = create_allowed(storage)

    def claim(worker: str):
        return storage.claim_execution(effect.effect_id, worker, ttl=20)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ["worker-a", "worker-b"]))

    assert sum(isinstance(result, Claim) for result in results) == 1
    assert sum(isinstance(result, ClaimDenial) for result in results) == 1


def test_stale_worker_cannot_complete_after_lease_expiry(storage_and_clock) -> None:
    storage, clock = storage_and_clock
    effect = create_allowed(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-a", ttl=2)
    assert isinstance(claim, Claim)
    clock.advance(3)

    assert storage.expire_leases(limit=10) == 1
    result = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-1"}),
    )

    assert result == ClaimDenial("stale_fence_or_state")


def test_unknown_can_be_looked_up_before_negative_result_is_trusted(storage_and_clock) -> None:
    storage, clock = storage_and_clock
    effect = create_allowed(storage)
    claim = storage.claim_execution(effect.effect_id, "worker", ttl=20)
    assert isinstance(claim, Claim)
    unknown = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="response lost"),
    )
    assert unknown.state is EffectState.UNKNOWN

    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=5)
    assert isinstance(reconcile, Claim)
    with pytest.raises(InvalidState, match="settle window"):
        storage.resolve_unknown(
            effect.effect_id,
            reconcile.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED),
        )

    clock.advance(10)
    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler-2", ttl=5)
    assert isinstance(reconcile, Claim)
    resolved = storage.resolve_unknown(
        effect.effect_id,
        reconcile.fence,
        ReconcileResolution(ReconcileKind.NOT_EXECUTED),
    )
    assert resolved.state is EffectState.INTENDED


def test_blind_effect_does_not_auto_retry(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    effect = create_allowed(storage, make_spec(contract=ContractClass.BLIND))
    claim = storage.claim_execution(effect.effect_id, "worker", ttl=20)
    assert isinstance(claim, Claim)
    storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="unknown"),
    )
    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=10)
    assert isinstance(reconcile, Claim)

    with pytest.raises(InvalidState, match="BLIND effects"):
        storage.resolve_unknown(
            effect.effect_id,
            reconcile.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED),
        )


def test_budget_limit_is_atomic_with_intent(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)
    budget = BudgetRequest("refund:customer:1", 80, 900, 100)
    storage.record_intent(make_spec(), [budget])
    another = make_spec(key="contract-run/root/refund/order-2", fingerprint="args-2")

    with pytest.raises(BudgetExceeded):
        storage.record_intent(another, [BudgetRequest("refund:customer:1", 30, 900, 100)])

    report = storage.verify_integrity()
    assert report.ok is True


def test_storage_integrity_is_clean_after_successful_effect(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    effect = create_allowed(storage)
    claim = storage.claim_execution(effect.effect_id, "worker", ttl=20)
    assert isinstance(claim, Claim)
    storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-1"}),
    )

    report = storage.verify_integrity()

    assert report.ok is True
    assert report.violations == ()


def test_concurrent_approval_request_and_decision_are_first_wins(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)
    effect = storage.record_intent(make_spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.REQUIRE_APPROVAL, "policy-v1"),
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        approvals = list(
            pool.map(
                lambda worker: storage.request_approval(effect.effect_id, expires_at=2_000.0),
                ("approver-a", "approver-b"),
            )
        )
    assert approvals[0] == approvals[1]

    with ThreadPoolExecutor(max_workers=2) as pool:
        decisions = list(
            pool.map(
                lambda worker: storage.decide_approval(
                    approvals[0].approval_id, granted=True, who=worker
                ),
                ("approver-a", "approver-b"),
            )
        )
    assert all(item.status is ApprovalStatus.GRANTED for item in decisions)
    assert storage.record_intent(make_spec()).effect.state is EffectState.INTENDED


def test_concurrent_policy_decisions_are_first_wins(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    admit(storage)
    effect = storage.record_intent(make_spec()).effect
    decisions = (
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-allow", "allowed"),
        PolicyDecision(PolicyDecisionKind.DENY, "policy-deny", "denied"),
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda decision: storage.record_policy_decision(effect.effect_id, decision),
                decisions,
            )
        )

    assert results[0] == results[1]
    stored_effect = storage.record_intent(make_spec()).effect
    expected_state = (
        EffectState.INTENDED
        if results[0].decision is PolicyDecisionKind.ALLOW
        else EffectState.DENIED
    )
    assert stored_effect.state is expected_state


def test_get_effect_returns_latest_durable_state(storage_and_clock) -> None:
    storage, _ = storage_and_clock
    effect = create_allowed(storage)
    current = storage.get_effect(effect.effect_id)
    assert current.effect_id == effect.effect_id
    assert current.state is EffectState.INTENDED
    assert current.version == effect.version + 1

    claim = storage.claim_execution(effect.effect_id, "worker", ttl=10)
    assert isinstance(claim, Claim)
    updated = storage.get_effect(effect.effect_id)
    assert updated.state is EffectState.EXECUTING
    assert updated.fence == claim.fence
