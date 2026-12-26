from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from plugpull.core.clock import Clock
from plugpull.core.errors import ArgsConflict, BudgetExceeded, InvalidState, RunNotFound
from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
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
from plugpull.storage.sqlite import SQLiteStorage


class FakeClock(Clock):
    def __init__(self, value: float = 1_000.0) -> None:
        self.value = value

    def now(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def storage(tmp_path, clock: FakeClock) -> SQLiteStorage:
    result = SQLiteStorage(
        tmp_path / "conformance.db",
        clock=clock,
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    result.initialize()
    return result


def spec(
    *,
    effect_key: str = "run-1/root/refund/order-1",
    run_id: str = "run-1",
    args_fingerprint: str = "args-1",
    contract: ContractClass = ContractClass.IDEMPOTENT_KEYED,
) -> EffectSpec:
    return EffectSpec(
        effect_key=effect_key,
        run_id=run_id,
        scope_path="root",
        tool="issue_refund",
        tool_version="1",
        contract_class=contract,
        key_material_hash="business-key-hash",
        args_fingerprint=args_fingerprint,
        args_redacted={"order_id": "order-1", "amount": 50},
    )


def admit(storage: SQLiteStorage) -> None:
    storage.begin_run("run-1", "input-1")


def create_allowed_effect(storage: SQLiteStorage, *, effect: EffectSpec | None = None):
    admit(storage)
    record = storage.record_intent(effect or spec()).effect
    decision = storage.record_policy_decision(
        record.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1", "within limits"),
    )
    assert decision.decision is PolicyDecisionKind.ALLOW
    return record


def test_begin_run_is_idempotent_and_first_input_fingerprint_wins(
    storage: SQLiteStorage,
) -> None:
    first = storage.begin_run("run-1", "fingerprint-a")
    second = storage.begin_run("run-1", "fingerprint-b")

    assert first == second
    assert second.input_fingerprint == "fingerprint-a"
    with storage.connection() as connection:
        assert (
            connection.execute(
                "SELECT COUNT(*) FROM pp_events WHERE type = 'RUN_BEGAN'"
            ).fetchone()[0]
            == 1
        )


def test_record_intent_is_deterministic_and_idempotent(storage: SQLiteStorage) -> None:
    admit(storage)
    first = storage.record_intent(spec())
    second = storage.record_intent(spec())

    assert first.created is True
    assert second.created is False
    assert first.effect.effect_id == second.effect.effect_id
    assert first.effect.state is EffectState.INTENDED


def test_record_intent_requires_an_admitted_run(storage: SQLiteStorage) -> None:
    with pytest.raises(RunNotFound):
        storage.record_intent(spec())


def test_args_conflict_is_recorded_and_does_not_create_a_second_effect(
    storage: SQLiteStorage,
) -> None:
    admit(storage)
    original = storage.record_intent(spec())

    with pytest.raises(ArgsConflict):
        storage.record_intent(spec(args_fingerprint="different-args"))

    with storage.connection() as connection:
        assert connection.execute("SELECT COUNT(*) FROM pp_effects").fetchone()[0] == 1
        assert (
            connection.execute(
                "SELECT COUNT(*) FROM pp_events WHERE type = 'ARGS_CONFLICT'"
            ).fetchone()[0]
            == 1
        )
    assert original.effect.state is EffectState.INTENDED


def test_budget_reservation_is_atomic_and_enforces_limit(storage: SQLiteStorage) -> None:
    admit(storage)
    request = BudgetRequest("refund:customer:42", 80.0, 900.0, 100.0)
    created = storage.record_intent(spec(), [request])
    assert created.created

    second = spec(
        effect_key="run-1/root/refund/order-2",
        args_fingerprint="args-2",
    )
    with pytest.raises(BudgetExceeded):
        storage.record_intent(second, [BudgetRequest("refund:customer:42", 30, 900, 100)])

    with storage.connection() as connection:
        assert connection.execute("SELECT COUNT(*) FROM pp_effects").fetchone()[0] == 1
        budget = connection.execute("SELECT held, consumed FROM pp_budgets").fetchone()
        assert budget["held"] == 80.0
        assert budget["consumed"] == 0.0


def test_policy_decision_is_first_wins(storage: SQLiteStorage) -> None:
    admit(storage)
    effect = storage.record_intent(spec()).effect
    allow = PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1", "allowed")
    deny = PolicyDecision(PolicyDecisionKind.DENY, "policy-v2", "changed mind")

    assert storage.record_policy_decision(effect.effect_id, allow) == allow
    assert storage.record_policy_decision(effect.effect_id, deny) == allow


def test_policy_deny_transitions_to_denied(storage: SQLiteStorage) -> None:
    admit(storage)
    effect = storage.record_intent(spec()).effect

    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.DENY, "policy-v1", "not eligible"),
    )

    assert _state(storage, effect.effect_id) is EffectState.DENIED
    assert isinstance(storage.claim_execution(effect.effect_id, "worker-1", ttl=10), ClaimDenial)


def test_claim_execution_increments_fence_and_attempt_count(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)

    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)

    assert claim == Claim(fence=1, attempt_no=1)
    current = _effect(storage, effect.effect_id)
    assert current.state is EffectState.EXECUTING
    assert current.fence == 1
    assert current.attempt_count == 1


def test_only_one_worker_can_claim_an_effect(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)

    def claim(worker: str):
        return storage.claim_execution(effect.effect_id, worker, ttl=20)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ["worker-a", "worker-b"]))

    assert sum(isinstance(result, Claim) for result in results) == 1
    assert sum(isinstance(result, ClaimDenial) for result in results) == 1


def test_renew_lease_requires_current_unexpired_fence(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(claim, Claim)

    assert storage.renew_lease(effect.effect_id, claim.fence, ttl=20) is True
    assert storage.renew_lease(effect.effect_id, claim.fence + 1, ttl=20) is False
    clock.advance(21)
    assert storage.renew_lease(effect.effect_id, claim.fence, ttl=20) is False


def test_complete_committed_stores_result_and_rejects_replay(
    storage: SQLiteStorage,
) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)

    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-123"}, "provider-123"),
    )

    assert completed.state is EffectState.COMMITTED
    replay = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-123"}),
    )
    assert isinstance(replay, ClaimDenial)


def test_complete_retry_returns_effect_to_intended(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)

    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.RETRY, not_before=1_005.0, error_detail="429"),
    )

    assert completed.state is EffectState.INTENDED
    assert storage.claim_execution(effect.effect_id, "worker-2", ttl=20) == ClaimDenial(
        "retry_not_due"
    )


def test_retry_exhaustion_becomes_failed(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)
    for attempt in range(3):
        claim = storage.claim_execution(effect.effect_id, f"worker-{attempt}", ttl=20)
        assert isinstance(claim, Claim)
        completed = storage.complete(
            effect.effect_id,
            claim.fence,
            ExecutionOutcome(OutcomeKind.RETRY, not_before=1_000.0),
        )
    assert completed.state is EffectState.FAILED


def test_ambiguous_completion_becomes_unknown(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)

    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="timeout after send"),
    )

    assert completed.state is EffectState.UNKNOWN


def test_expired_execution_lease_moves_to_unknown_and_bumps_fence(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(claim, Claim)
    clock.advance(6)

    assert storage.expire_leases(limit=10) == 1
    current = _effect(storage, effect.effect_id)
    assert current.state is EffectState.UNKNOWN
    assert current.fence == claim.fence + 1
    assert storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"ok": True}),
    ) == ClaimDenial("stale_fence_or_state")


def test_reconcile_claim_is_exclusive_and_resolution_is_fenced(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    clock.advance(6)
    assert storage.expire_leases(limit=1) == 1

    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler-a", ttl=5)
    assert isinstance(reconcile, Claim)
    assert storage.claim_reconcile(effect.effect_id, "reconciler-b", ttl=5) == ClaimDenial(
        "reconcile_already_claimed"
    )
    resolved = storage.resolve_unknown(
        effect.effect_id,
        reconcile.fence,
        ReconcileResolution(ReconcileKind.COMMITTED, {"refund_id": "r-1"}),
    )
    assert resolved.state is EffectState.COMMITTED


def test_not_executed_resolution_obeys_settle_window(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    clock.advance(6)
    storage.expire_leases(limit=1)
    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=5)
    assert isinstance(reconcile, Claim)

    with pytest.raises(InvalidState, match="settle window"):
        storage.resolve_unknown(
            effect.effect_id,
            reconcile.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED),
        )

    clock.advance(10)
    # The reconciliation lease also expires; claim it again and use the new fence.
    retry_claim = storage.claim_reconcile(effect.effect_id, "reconciler-b", ttl=5)
    assert isinstance(retry_claim, Claim)
    resolved = storage.resolve_unknown(
        effect.effect_id,
        retry_claim.fence,
        ReconcileResolution(ReconcileKind.NOT_EXECUTED),
    )
    assert resolved.state is EffectState.INTENDED


def test_approval_is_bound_to_arguments_and_policy_version(
    storage: SQLiteStorage,
) -> None:
    admit(storage)
    effect = storage.record_intent(spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.REQUIRE_APPROVAL, "policy-v1", "high value"),
    )
    approval = storage.request_approval(effect.effect_id, expires_at=1_100.0)

    assert storage.claim_execution(effect.effect_id, "worker", ttl=10) == ClaimDenial(
        "effect_not_intended:AWAITING_APPROVAL"
    )
    granted = storage.decide_approval(
        approval.approval_id,
        granted=True,
        who="operator-1",
        reason="verified",
    )
    assert granted.status.value == "GRANTED"
    assert _state(storage, effect.effect_id) is EffectState.INTENDED
    assert isinstance(storage.claim_execution(effect.effect_id, "worker", ttl=10), Claim)


def test_budget_finalize_is_idempotent(storage: SQLiteStorage) -> None:
    admit(storage)
    effect = storage.record_intent(
        spec(), [BudgetRequest("refund:customer:42", 25, 900, 100)]
    ).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"),
    )
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)
    storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-1"}),
    )
    storage.finalize_budget(effect.effect_id, OutcomeKind.COMMITTED)

    with storage.connection() as connection:
        row = connection.execute("SELECT held, consumed FROM pp_budgets").fetchone()
    assert row["held"] == 0
    assert row["consumed"] == 25


def test_due_work_returns_intended_effects(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)

    due = storage.due_work(limit=10)

    assert [item.effect_id for item in due] == [effect.effect_id]


def test_integrity_verification_accepts_legal_lifecycle(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)
    storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-1"}),
    )

    report = storage.verify_integrity()

    assert report.ok is True
    assert report.violations == ()


def _state(storage: SQLiteStorage, effect_id: str) -> EffectState:
    return _effect(storage, effect_id).state


def _effect(storage: SQLiteStorage, effect_id: str):
    with storage.connection() as connection:
        row = connection.execute(
            "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
        ).fetchone()
    assert row is not None
    from plugpull.core.types import EffectRecord

    return EffectRecord(
        effect_id=row["effect_id"],
        effect_key=row["effect_key"],
        run_id=row["run_id"],
        state=EffectState(row["state"]),
        version=row["version"],
        fence=row["fence"],
        attempt_count=row["attempt_count"],
    )


def test_approval_expiry_denies_effect(storage: SQLiteStorage, clock: FakeClock) -> None:
    admit(storage)
    effect = storage.record_intent(spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.REQUIRE_APPROVAL, "policy-v1", "high value"),
    )
    approval = storage.request_approval(effect.effect_id, expires_at=1_005.0)
    clock.advance(5)

    decided = storage.decide_approval(
        approval.approval_id,
        granted=True,
        who="operator-1",
    )

    assert decided.status.value == "EXPIRED"
    assert _state(storage, effect.effect_id) is EffectState.DENIED


def test_operator_can_resolve_needs_human_to_failed(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage, effect=spec(contract=ContractClass.BLIND))
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    storage.complete(
        effect.effect_id,
        execution.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="blind outcome"),
    )
    clock.advance(10)
    reconciliation = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=10)
    assert isinstance(reconciliation, Claim)
    storage.resolve_unknown(
        effect.effect_id,
        reconciliation.fence,
        ReconcileResolution(ReconcileKind.NEEDS_HUMAN, reason="blind tool"),
    )

    resolved = storage.operator_resolve(
        effect.effect_id,
        resolution=ReconcileResolution(ReconcileKind.FAILED),
        who="operator-1",
        reason="provider confirmed no effect occurred",
    )

    assert resolved.state is EffectState.FAILED


def test_operator_resolution_is_rejected_outside_needs_human(storage: SQLiteStorage) -> None:
    effect = create_allowed_effect(storage)

    with pytest.raises(InvalidState, match="Only NEEDS_HUMAN"):
        storage.operator_resolve(
            effect.effect_id,
            resolution=ReconcileResolution(ReconcileKind.FAILED),
            who="operator-1",
            reason="not applicable",
        )


def test_budget_reservation_is_atomic_under_concurrent_intents(
    storage: SQLiteStorage,
) -> None:
    admit(storage)
    requests = [
        spec(effect_key="run-1/root/refund/concurrent-a", args_fingerprint="a"),
        spec(effect_key="run-1/root/refund/concurrent-b", args_fingerprint="b"),
    ]

    def reserve(effect_spec: EffectSpec):
        try:
            return storage.record_intent(
                effect_spec,
                [BudgetRequest("refund:customer:99", 60.0, 900.0, 100.0)],
            )
        except BudgetExceeded:
            return "rejected"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(reserve, requests))

    assert sum(result != "rejected" for result in results) == 1
    assert sum(result == "rejected" for result in results) == 1
    with storage.connection() as connection:
        row = connection.execute("SELECT held FROM pp_budgets").fetchone()
        assert row["held"] == 60.0
        assert connection.execute("SELECT COUNT(*) FROM pp_effects").fetchone()[0] == 1


def test_duplicate_intent_does_not_duplicate_budget_hold(storage: SQLiteStorage) -> None:
    admit(storage)
    request = BudgetRequest("refund:customer:42", 25.0, 900.0, 100.0)
    storage.record_intent(spec(), [request])
    duplicate = storage.record_intent(spec(), [request])

    assert duplicate.created is False
    with storage.connection() as connection:
        assert connection.execute("SELECT COUNT(*) FROM pp_budget_holds").fetchone()[0] == 1
        assert connection.execute("SELECT held FROM pp_budgets").fetchone()[0] == 25.0


def test_integrity_verifier_detects_an_illegal_journal_transition(
    storage: SQLiteStorage,
) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=20)
    assert isinstance(claim, Claim)
    storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.COMMITTED, {"refund_id": "r-1"}),
    )
    with storage.transaction() as connection:
        connection.execute(
            """INSERT INTO pp_events (
                   ts, run_id, effect_id, type, from_state, to_state
               ) VALUES (?, ?, ?, ?, ?, ?)""",
            (
                1_100.0,
                "run-1",
                effect.effect_id,
                "CORRUPTED_TRANSITION",
                EffectState.COMMITTED.value,
                EffectState.INTENDED.value,
            ),
        )

    report = storage.verify_integrity()

    assert report.ok is False
    assert any("illegal_transition" in item for item in report.violations)


def test_integrity_verifier_detects_budget_accounting_corruption(
    storage: SQLiteStorage,
) -> None:
    admit(storage)
    effect = storage.record_intent(
        spec(), [BudgetRequest("refund:customer:42", 25.0, 900.0, 100.0)]
    ).effect
    with storage.transaction() as connection:
        connection.execute(
            "UPDATE pp_budgets SET held = 24 WHERE budget_key = 'refund:customer:42'"
        )

    report = storage.verify_integrity()

    assert report.ok is False
    assert any("budget_held_mismatch" in item for item in report.violations)
    assert effect.effect_id


def test_unknown_effect_is_due_for_lookup_before_settle_window(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    storage.complete(
        effect.effect_id,
        execution.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="response lost"),
    )

    due = storage.due_work(limit=10)

    assert [item.effect_id for item in due] == [effect.effect_id]
    # A positive lookup is useful immediately; only NOT_EXECUTED is settle-window gated.
    assert clock.now() < 1_010.0


def test_repeated_indeterminate_reconciliation_eventually_needs_human(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    storage.complete(
        effect.effect_id,
        execution.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="unknown"),
    )

    for attempt in range(3):
        claim = storage.claim_reconcile(effect.effect_id, f"reconciler-{attempt}", ttl=2)
        assert isinstance(claim, Claim)
        resolved = storage.resolve_unknown(
            effect.effect_id,
            claim.fence,
            ReconcileResolution(ReconcileKind.STILL_UNKNOWN, reason="provider indeterminate"),
        )
        if attempt < 2:
            assert resolved.state is EffectState.UNKNOWN
            clock.advance(3)
        else:
            assert resolved.state is EffectState.NEEDS_HUMAN


def test_policy_denial_releases_reserved_budget_atomically(storage: SQLiteStorage) -> None:
    admit(storage)
    effect = storage.record_intent(
        spec(), [BudgetRequest("refund:customer:42", 40.0, 900.0, 100.0)]
    ).effect

    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.DENY, "policy-v1", "not eligible"),
    )

    with storage.connection() as connection:
        budget = connection.execute("SELECT held, consumed FROM pp_budgets").fetchone()
        hold = connection.execute("SELECT status FROM pp_budget_holds").fetchone()
    assert budget["held"] == 0.0
    assert budget["consumed"] == 0.0
    assert hold["status"] == "RELEASED"


def test_blind_effect_cannot_be_automatically_marked_not_executed(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage, effect=spec(contract=ContractClass.BLIND))
    execution = storage.claim_execution(effect.effect_id, "worker-1", ttl=5)
    assert isinstance(execution, Claim)
    storage.complete(
        effect.effect_id,
        execution.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="unknown blind outcome"),
    )
    clock.advance(10)
    reconcile = storage.claim_reconcile(effect.effect_id, "reconciler", ttl=5)
    assert isinstance(reconcile, Claim)

    with pytest.raises(InvalidState, match="BLIND effects"):
        storage.resolve_unknown(
            effect.effect_id,
            reconcile.fence,
            ReconcileResolution(ReconcileKind.NOT_EXECUTED),
        )


def test_lease_renewal_never_shortens_the_existing_lease(
    storage: SQLiteStorage,
    clock: FakeClock,
) -> None:
    effect = create_allowed_effect(storage)
    claim = storage.claim_execution(effect.effect_id, "worker-1", ttl=60)
    assert isinstance(claim, Claim)

    assert storage.renew_lease(effect.effect_id, claim.fence, ttl=5) is True
    with storage.connection() as connection:
        expiry = connection.execute(
            "SELECT lease_expires_at FROM pp_effects WHERE effect_id = ?",
            (effect.effect_id,),
        ).fetchone()[0]
    assert expiry == clock.now() + 60
