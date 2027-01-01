from __future__ import annotations

import pytest

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    Claim,
    ContractClass,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


def _spec() -> EffectSpec:
    return EffectSpec(
        effect_key="runtime-test/refund-1",
        run_id="runtime-test",
        scope_path="root/refunds",
        tool="oracle.refunds.create",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash="stable-key-hash",
        args_fingerprint="stable-args-fingerprint",
        args_redacted={"logical_id": "refund-1", "amount": 125},
    )


def _runtime(tmp_path) -> EffectRuntime:
    storage = SQLiteStorage(tmp_path / "runtime.db", settle_window_seconds=0.0)
    storage.initialize()
    return EffectRuntime(storage, worker_id="unit-worker", lease_ttl=10.0)


def test_prepare_is_idempotent_across_restarts(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    first = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    second = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.DENY, "policy-v2"))

    assert first.effect_id == second.effect_id
    assert second.state is EffectState.INTENDED
    # Storage's first-wins policy decision remains ALLOW, allowing one claim.
    assert isinstance(runtime.claim(second.effect_id), Claim)


def test_runtime_reconciles_one_committed_provider_record(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    claim = runtime.claim(effect.effect_id)
    assert isinstance(claim, Claim)
    unknown = runtime.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="response acknowledgement lost"),
    )
    assert unknown.state is EffectState.UNKNOWN

    resolved = runtime.reconcile_lookup(
        effect.effect_id,
        {
            "status": "FOUND",
            "effects": [
                {
                    "effect_id": "provider-effect-1",
                    "logical_id": "refund-1",
                    "status": "COMMITTED",
                }
            ],
        },
        expected_logical_id="refund-1",
    )
    assert resolved.state is EffectState.COMMITTED
    assert resolved.state is not EffectState.NEEDS_HUMAN


def test_runtime_fails_closed_for_duplicate_provider_records(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    claim = runtime.claim(effect.effect_id)
    assert isinstance(claim, Claim)
    runtime.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="acknowledgement lost"),
    )

    resolved = runtime.reconcile_lookup(
        effect.effect_id,
        {
            "status": "FOUND",
            "effects": [
                {
                    "effect_id": "provider-effect-1",
                    "logical_id": "refund-1",
                    "status": "COMMITTED",
                },
                {
                    "effect_id": "provider-effect-2",
                    "logical_id": "refund-1",
                    "status": "COMMITTED",
                },
            ],
        },
        expected_logical_id="refund-1",
    )
    assert resolved.state is EffectState.NEEDS_HUMAN


def test_runtime_fails_closed_when_lookup_logical_id_does_not_match(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    claim = runtime.claim(effect.effect_id)
    assert isinstance(claim, Claim)
    runtime.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(OutcomeKind.AMBIGUOUS, error_detail="acknowledgement lost"),
    )

    resolved = runtime.reconcile_lookup(
        effect.effect_id,
        {
            "status": "FOUND",
            "effects": [
                {
                    "effect_id": "unrelated-provider-effect",
                    "logical_id": "different-refund",
                    "status": "COMMITTED",
                }
            ],
        },
        expected_logical_id="refund-1",
    )
    assert resolved.state is EffectState.NEEDS_HUMAN


@pytest.mark.parametrize("lease_ttl", [True, False])
def test_runtime_rejects_boolean_lease_ttl(tmp_path, lease_ttl: bool) -> None:
    storage = SQLiteStorage(tmp_path / "boolean-lease.db")
    with pytest.raises(ValueError, match="lease_ttl"):
        EffectRuntime(storage, worker_id="unit-worker", lease_ttl=lease_ttl)


def test_runtime_rejects_boolean_reconcile_ttl(tmp_path) -> None:
    runtime = _runtime(tmp_path)

    with pytest.raises(ValueError, match="reconcile_ttl"):
        runtime.reconcile_lookup(
            "missing-effect",
            {"status": "NOT_FOUND", "effects": []},
            reconcile_ttl=True,
        )


@pytest.mark.parametrize("ttl", [True, False])
def test_storage_rejects_boolean_reconcile_ttl(tmp_path, ttl: bool) -> None:
    storage = SQLiteStorage(tmp_path / "boolean-reconcile.db")
    storage.initialize()

    with pytest.raises(ValueError, match="ttl"):
        storage.claim_reconcile("missing-effect", "reconciler", ttl=ttl)


def test_runtime_renews_execution_lease_using_configured_ttl(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    claim = runtime.claim(effect.effect_id)
    assert isinstance(claim, Claim)

    assert runtime.renew_lease(effect.effect_id, claim.fence) is True
    assert runtime.renew_lease(effect.effect_id, claim.fence + 1) is False
    runtime.storage.close()


def test_runtime_reads_current_durable_effect_state(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))

    assert runtime.get_effect(effect.effect_id) == effect
    claim = runtime.claim(effect.effect_id)
    assert isinstance(claim, Claim)
    current = runtime.get_effect(effect.effect_id)
    assert current.state is EffectState.EXECUTING
    assert current.fence == claim.fence
    runtime.storage.close()
