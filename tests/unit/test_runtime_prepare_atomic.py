from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from plugpull.core.errors import ArgsConflict
from plugpull.core.state_machine import EffectState
from plugpull.core.types import ContractClass, EffectSpec, PolicyDecision, PolicyDecisionKind
from plugpull.failpoints import FailpointTriggered, configure_failpoints
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class CountingSQLiteStorage(SQLiteStorage):
    """SQLite backend that exposes transaction-boundary counts to this test."""

    def __init__(self, database: str | Path) -> None:
        super().__init__(database, settle_window_seconds=0.0)
        self.transaction_count = 0

    @contextmanager
    def transaction(
        self, *, failpoint_operation: str | None = None
    ) -> Iterator[sqlite3.Connection]:
        self.transaction_count += 1
        with super().transaction(failpoint_operation=failpoint_operation) as connection:
            yield connection


def _spec(
    *,
    effect_key: str = "atomic-prepare/refund-1",
    run_id: str = "atomic-prepare-run",
    fingerprint: str = "args-v1",
) -> EffectSpec:
    return EffectSpec(
        effect_key=effect_key,
        run_id=run_id,
        scope_path="root/refunds",
        tool="oracle.refunds.create",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash="stable-key-hash",
        args_fingerprint=fingerprint,
        args_redacted={"logical_id": "refund-1", "amount": 125},
    )


def _runtime(storage: SQLiteStorage) -> EffectRuntime:
    storage.initialize()
    return EffectRuntime(storage, worker_id="atomic-prepare-worker", lease_ttl=10.0)


@pytest.fixture(autouse=True)
def reset_failpoints() -> Iterator[None]:
    configure_failpoints(None)
    yield
    configure_failpoints(None)


def _arm(point: str) -> None:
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


def test_runtime_prepare_uses_one_write_transaction_and_preserves_event_order(
    tmp_path: Path,
) -> None:
    storage = CountingSQLiteStorage(tmp_path / "single-prepare-transaction.sqlite3")
    runtime = _runtime(storage)

    effect = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))

    assert storage.transaction_count == 1
    assert effect.state is EffectState.INTENDED
    events = storage.events_for_effect(effect.effect_id)
    assert [event["type"] for event in events] == ["INTENT_RECORDED", "POLICY_ALLOWED"]

    with storage.connection() as connection:
        run_events = connection.execute(
            "SELECT type FROM pp_events WHERE run_id = ? ORDER BY event_id",
            (effect.run_id,),
        ).fetchall()
    assert [row["type"] for row in run_events] == [
        "RUN_BEGAN",
        "INTENT_RECORDED",
        "POLICY_ALLOWED",
    ]


def test_runtime_prepare_is_idempotent_and_policy_remains_first_wins(
    tmp_path: Path,
) -> None:
    storage = SQLiteStorage(tmp_path / "idempotent-prepare.sqlite3")
    runtime = _runtime(storage)
    first = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))
    second = runtime.prepare(
        _spec(), PolicyDecision(PolicyDecisionKind.DENY, "policy-v2", "later policy")
    )

    assert second.effect_id == first.effect_id
    assert second.state is EffectState.INTENDED
    events = storage.events_for_effect(first.effect_id)
    assert [event["type"] for event in events].count("INTENT_RECORDED") == 1
    assert [event["type"] for event in events].count("POLICY_ALLOWED") == 1


def test_runtime_prepare_persists_approval_required_state_atomically(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "approval-prepare.sqlite3")
    runtime = _runtime(storage)

    effect = runtime.prepare(
        _spec(), PolicyDecision(PolicyDecisionKind.REQUIRE_APPROVAL, "policy-v1")
    )

    assert effect.state is EffectState.AWAITING_APPROVAL
    events = storage.events_for_effect(effect.effect_id)
    assert [event["type"] for event in events] == [
        "INTENT_RECORDED",
        "POLICY_REQUIRE_APPROVAL",
    ]


def test_runtime_prepare_persists_denial_state_atomically(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "denied-prepare.sqlite3")
    runtime = _runtime(storage)

    effect = runtime.prepare(
        _spec(), PolicyDecision(PolicyDecisionKind.DENY, "policy-v1", "not permitted")
    )

    assert effect.state is EffectState.DENIED
    events = storage.events_for_effect(effect.effect_id)
    assert [event["type"] for event in events] == ["INTENT_RECORDED", "POLICY_DENY"]


def test_runtime_prepare_commits_conflict_event_before_raising(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "prepare-conflict.sqlite3")
    runtime = _runtime(storage)
    original = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))

    with pytest.raises(ArgsConflict):
        runtime.prepare(
            _spec(fingerprint="different-args", run_id="second-run"),
            PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"),
        )

    events = storage.events_for_effect(original.effect_id)
    assert [event["type"] for event in events].count("ARGS_CONFLICT") == 1
    with storage.connection() as connection:
        second_run = connection.execute(
            "SELECT run_id FROM pp_runs WHERE run_id = 'second-run'"
        ).fetchone()
    assert second_run is not None


@pytest.mark.parametrize("point", ["runtime.prepare.before_txn", "runtime.prepare.mid_txn"])
def test_runtime_prepare_rolls_back_everything_before_commit(tmp_path: Path, point: str) -> None:
    storage = SQLiteStorage(tmp_path / f"rollback-{point.replace('.', '-')}.sqlite3")
    runtime = _runtime(storage)
    _arm(point)

    with pytest.raises(FailpointTriggered, match=point):
        runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))

    configure_failpoints(None)
    with storage.connection() as connection:
        run_count = connection.execute("SELECT COUNT(*) FROM pp_runs").fetchone()[0]
        effect_count = connection.execute("SELECT COUNT(*) FROM pp_effects").fetchone()[0]
        event_count = connection.execute("SELECT COUNT(*) FROM pp_events").fetchone()[0]
    assert run_count == 0
    assert effect_count == 0
    assert event_count == 0


def test_runtime_prepare_after_commit_failpoint_preserves_complete_preparation(
    tmp_path: Path,
) -> None:
    storage = SQLiteStorage(tmp_path / "after-commit-prepare.sqlite3")
    runtime = _runtime(storage)
    _arm("runtime.prepare.after_commit")

    with pytest.raises(FailpointTriggered, match="runtime.prepare.after_commit"):
        runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.ALLOW, "policy-v1"))

    configure_failpoints(None)
    resumed = runtime.prepare(_spec(), PolicyDecision(PolicyDecisionKind.DENY, "policy-v2"))
    assert resumed.state is EffectState.INTENDED
    events = storage.events_for_effect(resumed.effect_id)
    assert [event["type"] for event in events] == ["INTENT_RECORDED", "POLICY_ALLOWED"]
