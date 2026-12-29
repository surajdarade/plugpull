"""PostgreSQL-specific concurrency checks; run with PLUGPULL_TEST_POSTGRES_DSN."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from plugpull.core.clock import SystemClock
from plugpull.core.errors import BudgetExceeded
from plugpull.core.types import BudgetRequest, ContractClass, EffectSpec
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


def test_postgres_event_journal_is_atomic_with_effect_transitions(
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
