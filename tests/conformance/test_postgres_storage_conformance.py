"""PostgreSQL-specific concurrency checks; run with PLUGPULL_TEST_POSTGRES_DSN."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from plugpull.core.clock import SystemClock
from plugpull.core.errors import BudgetExceeded
from plugpull.core.types import (
    BudgetRequest,
    Claim,
    ContractClass,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.failpoints import FailpointTriggered, configure_failpoints
from plugpull.storage.postgres import PostgresStorage

POSTGRES_DSN = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(
    not POSTGRES_DSN,
    reason="set PLUGPULL_TEST_POSTGRES_DSN to run PostgreSQL conformance tests",
)


@pytest.fixture
def postgres_storage() -> PostgresStorage:
    assert POSTGRES_DSN is not None
    storage = PostgresStorage(
        POSTGRES_DSN, clock=SystemClock(), schema=f"plugpull_test_{uuid4().hex}"
    )
    storage.initialize()
    try:
        yield storage
    finally:
        storage.drop_schema()
        storage.close()


@pytest.fixture(autouse=True)
def reset_failpoints():
    configure_failpoints(None)
    yield
    configure_failpoints(None)


def _arm_failpoint(point: str) -> None:
    configure_failpoints(
        {
            "failpoints": [
                {
                    "point": point,
                    "hit": 1,
                    "action": "RAISE",
                    "arg": f"injected at {point}",
                }
            ]
        }
    )


def _spec(run_id: str, order_id: str) -> EffectSpec:
    return EffectSpec(
        effect_key=f"{run_id}/root/refund/{order_id}",
        run_id=run_id,
        scope_path="root",
        tool="issue_refund",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=f"business-{order_id}",
        args_fingerprint=f"args-{order_id}",
        args_redacted={"order_id": order_id, "amount": 60},
    )


def test_postgres_atomic_budget_reservation_under_contention(
    postgres_storage: PostgresStorage,
) -> None:
    storage = postgres_storage
    run_id = f"pg-budget-{uuid4()}"
    storage.begin_run(run_id)
    budget_key = f"refund-customer-{uuid4()}"
    window_start = 1_800_000_000.0

    def reserve(order_id: str) -> str:
        try:
            storage.record_intent(
                _spec(run_id, order_id),
                [BudgetRequest(budget_key, 60.0, window_start, 100.0)],
            )
            return "reserved"
        except BudgetExceeded:
            return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(reserve, ("order-a", "order-b")))

    assert sorted(results) == ["denied", "reserved"]
    with storage.connection() as connection:
        row = connection.execute(
            "SELECT held, consumed FROM pp_budgets WHERE budget_key = ? AND window_start = ?",
            (budget_key, window_start),
        ).fetchone()
    assert row is not None
    assert row["held"] == pytest.approx(60.0)
    assert row["consumed"] == pytest.approx(0.0)
    assert storage.verify_integrity().ok


def test_postgres_event_journal_records_intent_transition(
    postgres_storage: PostgresStorage,
) -> None:
    storage = postgres_storage
    run_id = f"pg-events-{uuid4()}"
    storage.begin_run(run_id)
    effect = storage.record_intent(_spec(run_id, "order-a")).effect
    events = storage.events_for_effect(effect.effect_id)
    assert [event["type"] for event in events] == ["INTENT_RECORDED"]
    assert events[0]["to_state"] == "INTENDED"
    assert storage.verify_integrity().ok


def test_postgres_intent_and_event_roll_back_together_on_transaction_failure(
    postgres_storage: PostgresStorage,
) -> None:
    storage = postgres_storage
    run_id = f"pg-intent-rollback-{uuid4()}"
    storage.begin_run(run_id)
    effect = _spec(run_id, "order-intent-rollback")
    budget_key = f"refund-customer-{uuid4()}"
    budget_request = BudgetRequest(
        budget_key=budget_key,
        amount=60.0,
        window_start=1_800_000_000.0,
        limit_amount=100.0,
    )
    _arm_failpoint("intent.mid_txn")

    with pytest.raises(FailpointTriggered, match="intent.mid_txn"):
        storage.record_intent(effect, [budget_request])

    configure_failpoints(None)
    with storage.connection() as connection:
        effect_count = connection.execute(
            "SELECT COUNT(*) AS count FROM pp_effects WHERE effect_key = ?",
            (effect.effect_key,),
        ).fetchone()["count"]
        effect_event_count = connection.execute(
            "SELECT COUNT(*) AS count FROM pp_events WHERE run_id = ? AND effect_id IS NOT NULL",
            (run_id,),
        ).fetchone()["count"]
        budget_count = connection.execute(
            "SELECT COUNT(*) AS count FROM pp_budgets WHERE budget_key = ?",
            (budget_key,),
        ).fetchone()["count"]
        hold_count = connection.execute(
            "SELECT COUNT(*) AS count FROM pp_budget_holds WHERE budget_key = ?",
            (budget_key,),
        ).fetchone()["count"]

    assert effect_count == 0
    assert effect_event_count == 0
    assert budget_count == 0
    assert hold_count == 0
    assert storage.verify_integrity().ok


def test_postgres_completion_state_attempt_event_and_budget_roll_back_together(
    postgres_storage: PostgresStorage,
) -> None:
    storage = postgres_storage
    run_id = f"pg-complete-rollback-{uuid4()}"
    storage.begin_run(run_id)
    budget_key = f"refund-customer-{uuid4()}"
    budget_request = BudgetRequest(
        budget_key=budget_key,
        amount=60.0,
        window_start=1_800_000_000.0,
        limit_amount=100.0,
    )
    effect = storage.record_intent(
        _spec(run_id, "order-complete-rollback"), [budget_request]
    ).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1", "allowed"),
    )
    claim = storage.claim_execution(effect.effect_id, "worker-rollback", ttl=30.0)
    assert isinstance(claim, Claim)

    _arm_failpoint("complete.mid_txn")
    with pytest.raises(FailpointTriggered, match="complete.mid_txn"):
        storage.complete(
            effect.effect_id,
            claim.fence,
            ExecutionOutcome(
                OutcomeKind.COMMITTED,
                result={"refund_id": "refund-rollback"},
                provider_ref="provider-rollback",
            ),
        )

    configure_failpoints(None)
    with storage.connection() as connection:
        effect_row = connection.execute(
            "SELECT state, result, provider_ref, lease_owner, fence "
            "FROM pp_effects WHERE effect_id = ?",
            (effect.effect_id,),
        ).fetchone()
        attempt_row = connection.execute(
            "SELECT ended_at, outcome FROM pp_attempts WHERE effect_id = ? AND fence = ?",
            (effect.effect_id, claim.fence),
        ).fetchone()
        budget_row = connection.execute(
            "SELECT held, consumed FROM pp_budgets WHERE budget_key = ?",
            (budget_key,),
        ).fetchone()
        hold_row = connection.execute(
            "SELECT status FROM pp_budget_holds WHERE effect_id = ? AND budget_key = ?",
            (effect.effect_id, budget_key),
        ).fetchone()

    events = storage.events_for_effect(effect.effect_id)
    assert effect_row is not None
    assert effect_row["state"] == "EXECUTING"
    assert effect_row["result"] is None
    assert effect_row["provider_ref"] is None
    assert effect_row["lease_owner"] == "worker-rollback"
    assert effect_row["fence"] == claim.fence
    assert attempt_row is not None
    assert attempt_row["ended_at"] is None
    assert attempt_row["outcome"] is None
    assert budget_row is not None
    assert budget_row["held"] == pytest.approx(60.0)
    assert budget_row["consumed"] == pytest.approx(0.0)
    assert hold_row is not None
    assert hold_row["status"] == "HELD"
    assert [event["type"] for event in events] == [
        "INTENT_RECORDED",
        "BUDGET_RESERVED",
        "POLICY_ALLOWED",
        "EXECUTION_CLAIMED",
    ]
    assert storage.verify_integrity().ok
