from __future__ import annotations

import pytest

from plugpull.core.types import (
    ContractClass,
    EffectSpec,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.failpoints import (
    FailpointCatalog,
    FailpointTriggered,
    configure_failpoints,
)
from plugpull.storage.sqlite import SQLiteStorage


@pytest.fixture
def storage(tmp_path) -> SQLiteStorage:
    instance = SQLiteStorage(tmp_path / "failpoint-hooks.db")
    instance.initialize()
    instance.begin_run("run-1", "input-1")
    return instance


@pytest.fixture(autouse=True)
def reset_failpoints():
    configure_failpoints(None)
    yield
    configure_failpoints(None)


def effect_spec() -> EffectSpec:
    return EffectSpec(
        effect_key="run-1/root/refund/order-1",
        run_id="run-1",
        scope_path="root",
        tool="issue_refund",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash="business-key-hash",
        args_fingerprint="args-1",
        args_redacted={"order_id": "order-1", "amount": 50},
    )


def arm(point: str) -> None:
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


def test_intent_mid_transaction_failpoint_rolls_back(
    storage: SQLiteStorage,
) -> None:
    arm("intent.mid_txn")

    with pytest.raises(FailpointTriggered, match="intent.mid_txn"):
        storage.record_intent(effect_spec())

    configure_failpoints(None)
    with storage.connection() as connection:
        count = connection.execute("SELECT COUNT(*) FROM pp_effects").fetchone()[0]
    assert count == 0


def test_intent_after_commit_failpoint_preserves_durable_intent(
    storage: SQLiteStorage,
) -> None:
    arm("intent.after_commit")

    with pytest.raises(FailpointTriggered, match="intent.after_commit"):
        storage.record_intent(effect_spec())

    configure_failpoints(None)
    with storage.connection() as connection:
        row = connection.execute(
            "SELECT state FROM pp_effects WHERE effect_key = ?",
            (effect_spec().effect_key,),
        ).fetchone()
        event_count = connection.execute(
            "SELECT COUNT(*) FROM pp_events WHERE type = 'INTENT_RECORDED'"
        ).fetchone()[0]

    assert row is not None
    assert row["state"] == "INTENDED"
    assert event_count == 1


def test_claim_after_commit_failpoint_preserves_execution_claim(
    storage: SQLiteStorage,
) -> None:
    effect = storage.record_intent(effect_spec()).effect
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1", "allowed"),
    )
    arm("claim.after_commit")

    with pytest.raises(FailpointTriggered, match="claim.after_commit"):
        storage.claim_execution(effect.effect_id, "worker-1", ttl=30)

    configure_failpoints(None)
    with storage.connection() as connection:
        row = connection.execute(
            "SELECT state, fence, attempt_count FROM pp_effects WHERE effect_id = ?",
            (effect.effect_id,),
        ).fetchone()

    assert row is not None
    assert row["state"] == "EXECUTING"
    assert row["fence"] == 1
    assert row["attempt_count"] == 1


def test_mid_transaction_failpoint_rolls_back_transaction(
    storage: SQLiteStorage,
) -> None:
    arm("run.begin.mid_txn")

    with pytest.raises(FailpointTriggered, match="run.begin.mid_txn"):
        storage.begin_run("run-2", "input-2")

    configure_failpoints(None)
    with storage.connection() as connection:
        row = connection.execute("SELECT run_id FROM pp_runs WHERE run_id = 'run-2'").fetchone()
    assert row is None


def test_failpoint_catalog_contains_storage_crash_boundaries() -> None:
    catalog = FailpointCatalog.scan("src/plugpull/storage/sqlite.py")

    expected = {
        "runtime.prepare.before_txn",
        "runtime.prepare.mid_txn",
        "runtime.prepare.after_commit",
        "intent.before_txn",
        "intent.mid_txn",
        "intent.after_commit",
        "claim.after_commit",
        "complete.after_commit",
        "sweeper.after_expire",
        "reconcile.after_claim",
        "reconcile.after_resolve",
    }
    assert expected.issubset(set(catalog.points))
    assert catalog.dynamic_references == ()
