"""Backend-neutral transactional operations shared by relational storage backends.

The implementation owns PlugPull semantics; concrete backends provide a
connection context and an atomic transaction context.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

from plugpull.core.clock import Clock
from plugpull.core.errors import (
    ApprovalNotFound,
    ArgsConflict,
    BudgetExceeded,
    EffectNotFound,
    InvalidState,
    RunNotFound,
)
from plugpull.core.state_machine import EffectState, assert_transition_allowed
from plugpull.core.storage import Storage
from plugpull.core.types import (
    ApprovalRecord,
    ApprovalStatus,
    BudgetRequest,
    Claim,
    ClaimDenial,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    IntegrityReport,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
    ReconcileKind,
    ReconcileResolution,
    RecordIntentResult,
    RunRecord,
    RunStatus,
)

PLUGPULL_NAMESPACE = UUID("8d987b35-5708-4f9e-9a91-bb7a1b3bfc31")


def hit_transaction_failpoint(operation: str, phase: str) -> None:
    """Dispatch the shared transaction failpoint catalogue for SQL backends."""

    from plugpull.failpoints import fp

    points = {
        ("runtime.prepare", "before_txn"): "runtime.prepare.before_txn",
        ("runtime.prepare", "mid_txn"): "runtime.prepare.mid_txn",
        ("runtime.prepare", "after_commit"): "runtime.prepare.after_commit",
        ("run.begin", "before_txn"): "run.begin.before_txn",
        ("run.begin", "mid_txn"): "run.begin.mid_txn",
        ("run.begin", "after_commit"): "run.begin.after_commit",
        ("intent", "before_txn"): "intent.before_txn",
        ("intent", "mid_txn"): "intent.mid_txn",
        ("intent", "after_commit"): "intent.after_commit",
        ("policy", "before_txn"): "policy.before_persist",
        ("policy", "mid_txn"): "policy.mid_persist",
        ("policy", "after_commit"): "policy.after_persist",
        ("claim", "before_txn"): "claim.before_txn",
        ("claim", "mid_txn"): "claim.mid_txn",
        ("claim", "after_commit"): "claim.after_commit",
        ("complete", "before_txn"): "complete.before_txn",
        ("complete", "mid_txn"): "complete.mid_txn",
        ("complete", "after_commit"): "complete.after_commit",
        ("sweeper", "before_txn"): "sweeper.before_expire",
        ("sweeper", "mid_txn"): "sweeper.mid_expire",
        ("sweeper", "after_commit"): "sweeper.after_expire",
        ("reconcile.claim", "before_txn"): "reconcile.before_claim",
        ("reconcile.claim", "mid_txn"): "reconcile.mid_claim",
        ("reconcile.claim", "after_commit"): "reconcile.after_claim",
        ("reconcile.resolve", "before_txn"): "reconcile.before_resolve",
        ("reconcile.resolve", "mid_txn"): "reconcile.mid_resolve",
        ("reconcile.resolve", "after_commit"): "reconcile.after_resolve",
        ("approval.request", "before_txn"): "approval.before_request",
        ("approval.request", "mid_txn"): "approval.mid_request",
        ("approval.request", "after_commit"): "approval.requested",
    }
    try:
        fp(points[(operation, phase)])
    except KeyError as exc:
        raise ValueError(
            f"Unknown transaction failpoint operation/phase: {operation!r}/{phase!r}"
        ) from exc


class RelationalStorage(Storage):
    """Shared storage semantics for SQL backends using transactional connections."""

    clock: Clock
    max_attempts: int
    settle_window_seconds: float

    def connection(self) -> Any:
        raise NotImplementedError

    def transaction(self, *, failpoint_operation: str | None = None) -> Any:
        raise NotImplementedError

    def events_for_effect(self, effect_id: str) -> list[dict[str, Any]]:
        """Return the append-only event history for one effect.

        This read-only audit surface is intended for diagnostics and the crash
        harness. State changes remain owned by the Storage protocol methods.
        """

        with self.connection() as connection:
            rows = connection.execute(
                "SELECT * FROM pp_events WHERE effect_id = ? ORDER BY event_id",
                (effect_id,),
            ).fetchall()
        events: list[dict[str, Any]] = []
        for row in rows:
            raw_payload = row["payload"]
            payload = json.loads(raw_payload) if raw_payload is not None else None
            events.append(
                {
                    "event_id": int(row["event_id"]),
                    "timestamp_unix": float(row["ts"]),
                    "type": str(row["type"]),
                    "from_state": row["from_state"],
                    "to_state": row["to_state"],
                    "fence": None if row["fence"] is None else int(row["fence"]),
                    "worker_id": row["worker_id"],
                    "payload": payload,
                }
            )
        return events

    def begin_run(self, run_id: str, input_fingerprint: str | None = None) -> RunRecord:
        self._require_text(run_id, "run_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="run.begin") as connection:
            cursor = connection.execute(
                """INSERT INTO pp_runs (
                       run_id, status, input_fingerprint, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(run_id) DO NOTHING""",
                (run_id, RunStatus.ACTIVE.value, input_fingerprint, now, now),
            )
            created = cursor.rowcount == 1
            row = connection.execute("SELECT * FROM pp_runs WHERE run_id = ?", (run_id,)).fetchone()
            assert row is not None
            if created:
                self._event(
                    connection,
                    run_id=run_id,
                    event_type="RUN_BEGAN",
                    payload={"input_fingerprint": input_fingerprint},
                )
            return self._run_record(row)

    def record_intent(
        self,
        effect: EffectSpec,
        budget_requests: Sequence[BudgetRequest] = (),
    ) -> RecordIntentResult:
        self._validate_effect_spec(effect)
        self._validate_budget_requests(budget_requests)
        now = self.clock.now()
        with self.transaction(failpoint_operation="intent") as connection:
            result, conflict = self._record_intent_in_transaction(
                connection,
                effect,
                now=now,
                budget_requests=budget_requests,
            )

        # Commit the ARGS_CONFLICT event before reporting the domain error.
        if conflict is not None:
            raise conflict
        assert result is not None
        return result

    def _record_intent_in_transaction(
        self,
        connection: Any,
        effect: EffectSpec,
        *,
        now: float,
        budget_requests: Sequence[BudgetRequest] = (),
        verify_run: bool = True,
    ) -> tuple[RecordIntentResult | None, ArgsConflict | None]:
        """Apply intent admission inside a caller-owned transaction."""

        if verify_run:
            run = connection.execute(
                "SELECT run_id FROM pp_runs WHERE run_id = ?", (effect.run_id,)
            ).fetchone()
            if run is None:
                raise RunNotFound(f"Run {effect.run_id!r} has not been admitted")

        existing = connection.execute(
            "SELECT * FROM pp_effects WHERE effect_key = ?", (effect.effect_key,)
        ).fetchone()
        if existing is not None:
            if existing["args_fingerprint"] != effect.args_fingerprint:
                conflict = ArgsConflict(effect.effect_key, existing["effect_id"])
                self._event(
                    connection,
                    run_id=effect.run_id,
                    effect_id=existing["effect_id"],
                    event_type="ARGS_CONFLICT",
                    payload={
                        "incoming_args_fingerprint": effect.args_fingerprint,
                        "existing_args_fingerprint": existing["args_fingerprint"],
                    },
                )
                return None, conflict
            return RecordIntentResult(self._effect_record(existing), False), None

        effect_id = str(uuid5(PLUGPULL_NAMESPACE, effect.effect_key))
        redacted = self._json_dumps(effect.args_redacted)
        connection.execute(
            """INSERT INTO pp_effects (
                   effect_id, effect_key, run_id, scope_path, tool, tool_version,
                   contract_class, key_material_hash, args_fingerprint,
                   args_redacted, state, version, fence, attempt_count,
                   parent_effect_id, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, ?)""",
            (
                effect_id,
                effect.effect_key,
                effect.run_id,
                effect.scope_path,
                effect.tool,
                effect.tool_version,
                effect.contract_class.value,
                effect.key_material_hash,
                effect.args_fingerprint,
                redacted,
                EffectState.INTENDED.value,
                effect.parent_effect_id,
                now,
                now,
            ),
        )
        for request in sorted(
            budget_requests, key=lambda item: (item.budget_key, item.window_start)
        ):
            self._reserve_budget(connection, effect_id, request)
        self._event(
            connection,
            run_id=effect.run_id,
            effect_id=effect_id,
            event_type="INTENT_RECORDED",
            from_state=None,
            to_state=EffectState.INTENDED,
            payload={
                "effect_key": effect.effect_key,
                "tool": effect.tool,
                "contract_class": effect.contract_class.value,
            },
        )
        if budget_requests:
            self._event(
                connection,
                run_id=effect.run_id,
                effect_id=effect_id,
                event_type="BUDGET_RESERVED",
                payload={
                    "holds": [
                        {
                            "budget_key": item.budget_key,
                            "amount": item.amount,
                            "window_start": item.window_start,
                        }
                        for item in budget_requests
                    ]
                },
            )
        row = connection.execute(
            "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
        ).fetchone()
        assert row is not None
        return RecordIntentResult(self._effect_record(row), True), None

    def record_policy_decision(
        self,
        effect_id: str,
        decision: PolicyDecision,
    ) -> PolicyDecision:
        self._require_text(decision.version, "policy version")
        now = self.clock.now()
        with self.transaction(failpoint_operation="policy") as connection:
            return self._record_policy_decision_in_transaction(
                connection,
                effect_id,
                decision,
                now=now,
            )

    def _record_policy_decision_in_transaction(
        self,
        connection: Any,
        effect_id: str,
        decision: PolicyDecision,
        *,
        now: float,
    ) -> PolicyDecision:
        """Apply first-wins policy persistence inside a caller-owned transaction."""

        row = self._effect_row(connection, effect_id)
        if row["policy_decision"] is not None:
            return PolicyDecision(
                PolicyDecisionKind(row["policy_decision"]),
                row["policy_version"],
                row["policy_reason"],
            )
        if EffectState(row["state"]) is not EffectState.INTENDED:
            raise InvalidState("A policy decision can only be recorded for INTENDED effects")

        target: EffectState | None = None
        if decision.decision is PolicyDecisionKind.DENY:
            target = EffectState.DENIED
        elif decision.decision is PolicyDecisionKind.REQUIRE_APPROVAL:
            target = EffectState.AWAITING_APPROVAL

        persisted = connection.execute(
            """UPDATE pp_effects
               SET policy_version = ?, policy_decision = ?, policy_reason = ?,
                   updated_at = ?, version = version + 1
               WHERE effect_id = ? AND policy_decision IS NULL""",
            (decision.version, decision.decision.value, decision.reason, now, effect_id),
        )
        if persisted.rowcount != 1:
            latest = self._effect_row(connection, effect_id)
            if latest["policy_decision"] is None:
                raise InvalidState("Policy decision changed while applying first-wins update")
            return PolicyDecision(
                PolicyDecisionKind(latest["policy_decision"]),
                latest["policy_version"],
                latest["policy_reason"],
            )
        if target is None:
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="POLICY_ALLOWED",
                payload={"version": decision.version, "reason": decision.reason},
            )
        else:
            updated_row = self._effect_row(connection, effect_id)
            self._transition(
                connection,
                updated_row,
                target,
                event_type=f"POLICY_{decision.decision.value}",
                payload={"version": decision.version, "reason": decision.reason},
                now=now,
            )
            if target is EffectState.DENIED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
        return decision

    def prepare_effect(
        self,
        effect: EffectSpec,
        decision: PolicyDecision,
        *,
        input_fingerprint: str | None = None,
    ) -> EffectRecord:
        """Atomically admit a run, record intent, and persist its policy decision.

        This hot-path operation preserves the event order of the three legacy
        operations but commits them in one FULL-synchronous SQLite transaction.
        A crash before commit leaves none of the preparation records visible; a
        crash after commit leaves the complete prepared effect visible.
        """

        self._validate_effect_spec(effect)
        self._require_text(decision.version, "policy version")
        now = self.clock.now()
        conflict: ArgsConflict | None = None
        prepared: EffectRecord | None = None

        with self.transaction(failpoint_operation="runtime.prepare") as connection:
            created_run = (
                connection.execute(
                    """INSERT INTO pp_runs (
                       run_id, status, input_fingerprint, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(run_id) DO NOTHING""",
                    (effect.run_id, RunStatus.ACTIVE.value, input_fingerprint, now, now),
                ).rowcount
                == 1
            )
            if created_run:
                self._event(
                    connection,
                    run_id=effect.run_id,
                    event_type="RUN_BEGAN",
                    payload={"input_fingerprint": input_fingerprint},
                )

            intent, conflict = self._record_intent_in_transaction(
                connection,
                effect,
                now=now,
                verify_run=False,
            )
            if conflict is None:
                assert intent is not None
                self._record_policy_decision_in_transaction(
                    connection,
                    intent.effect.effect_id,
                    decision,
                    now=now,
                )
                row = self._effect_row(connection, intent.effect.effect_id)
                prepared = self._effect_record(row)

        # As with the legacy API, persist the conflict event before raising.
        if conflict is not None:
            raise conflict
        assert prepared is not None
        return prepared

    def request_approval(
        self,
        effect_id: str,
        *,
        expires_at: float | None,
    ) -> ApprovalRecord:
        now = self.clock.now()
        if expires_at is not None and (not math.isfinite(expires_at) or expires_at <= now):
            raise ValueError("expires_at must be finite and in the future")
        with self.transaction(failpoint_operation="approval.request") as connection:
            effect = self._effect_row(connection, effect_id)
            existing = connection.execute(
                "SELECT * FROM pp_approvals WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if existing is not None:
                return self._approval_record(existing)
            if (
                EffectState(effect["state"]) is not EffectState.AWAITING_APPROVAL
                or effect["policy_decision"] != PolicyDecisionKind.REQUIRE_APPROVAL.value
                or effect["policy_version"] is None
            ):
                raise InvalidState("Approval requires a persisted REQUIRE_APPROVAL decision")

            approval_id = str(uuid5(PLUGPULL_NAMESPACE, f"approval:{effect_id}"))
            inserted = connection.execute(
                """INSERT INTO pp_approvals (
                       approval_id, effect_id, args_fingerprint, policy_version,
                       status, requested_at, expires_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(approval_id) DO NOTHING""",
                (
                    approval_id,
                    effect_id,
                    effect["args_fingerprint"],
                    effect["policy_version"],
                    ApprovalStatus.PENDING.value,
                    now,
                    expires_at,
                ),
            )
            if inserted.rowcount == 1:
                self._event(
                    connection,
                    run_id=effect["run_id"],
                    effect_id=effect_id,
                    event_type="APPROVAL_REQUESTED",
                    payload={"approval_id": approval_id, "expires_at": expires_at},
                )
            created = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            assert created is not None
            return self._approval_record(created)

    def decide_approval(
        self,
        approval_id: str,
        *,
        granted: bool,
        who: str,
        reason: str | None = None,
    ) -> ApprovalRecord:
        self._require_text(who, "who")
        now = self.clock.now()
        with self.transaction() as connection:
            approval = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            if approval is None:
                raise ApprovalNotFound(f"Approval {approval_id!r} does not exist")
            if approval["status"] != ApprovalStatus.PENDING.value:
                return self._approval_record(approval)

            effect = self._effect_row(connection, approval["effect_id"])
            valid = (
                effect["args_fingerprint"] == approval["args_fingerprint"]
                and effect["policy_version"] == approval["policy_version"]
                and EffectState(effect["state"]) is EffectState.AWAITING_APPROVAL
            )
            expired = approval["expires_at"] is not None and now >= approval["expires_at"]
            was_granted = granted and valid and not expired
            status = (
                ApprovalStatus.GRANTED
                if was_granted
                else (ApprovalStatus.EXPIRED if expired else ApprovalStatus.DENIED)
            )
            final_reason = reason
            if not valid:
                final_reason = "approval binding no longer matches effect arguments or policy"
            elif expired:
                final_reason = "approval expired before decision"

            updated_approval = connection.execute(
                """UPDATE pp_approvals
                   SET status = ?, decided_by = ?, decided_at = ?, reason = ?
                   WHERE approval_id = ? AND status = 'PENDING'""",
                (status.value, who, now, final_reason, approval_id),
            )
            if updated_approval.rowcount != 1:
                latest = connection.execute(
                    "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
                ).fetchone()
                if latest is None:
                    raise ApprovalNotFound(f"Approval {approval_id!r} disappeared")
                return self._approval_record(latest)
            target = EffectState.INTENDED if was_granted else EffectState.DENIED
            self._transition(
                connection,
                effect,
                target,
                event_type="APPROVAL_GRANTED" if was_granted else "APPROVAL_DENIED",
                payload={"approval_id": approval_id, "who": who, "reason": final_reason},
                now=now,
            )
            if not was_granted:
                self._finalize_budget_rows(connection, effect["effect_id"], "RELEASED")
            updated = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            assert updated is not None
            return self._approval_record(updated)

    def claim_execution(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        self._validate_ttl(ttl)
        self._require_text(worker_id, "worker_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="claim") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.INTENDED:
                return ClaimDenial(f"effect_not_intended:{row['state']}")
            if row["policy_decision"] == PolicyDecisionKind.ALLOW.value:
                policy_allows = True
            elif row["policy_decision"] == PolicyDecisionKind.REQUIRE_APPROVAL.value:
                approval = connection.execute(
                    """SELECT 1 FROM pp_approvals
                       WHERE effect_id = ? AND status = 'GRANTED'
                         AND args_fingerprint = ? AND policy_version = ?""",
                    (effect_id, row["args_fingerprint"], row["policy_version"]),
                ).fetchone()
                policy_allows = approval is not None
            else:
                policy_allows = False
            if not policy_allows:
                return ClaimDenial("policy_not_allowed_or_approval_missing")
            if row["not_before"] is not None and row["not_before"] > now:
                return ClaimDenial("retry_not_due")

            assert_transition_allowed(EffectState.INTENDED, EffectState.EXECUTING)
            fence = int(row["fence"]) + 1
            attempt_no = int(row["attempt_count"]) + 1
            expires = now + ttl
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, fence = ?, attempt_count = ?, lease_owner = ?,
                       lease_expires_at = ?, not_before = NULL, settle_until = NULL,
                       updated_at = ?,
                       version = version + 1
                   WHERE effect_id = ? AND state = 'INTENDED' AND fence = ?""",
                (
                    EffectState.EXECUTING.value,
                    fence,
                    attempt_no,
                    worker_id,
                    expires,
                    now,
                    effect_id,
                    row["fence"],
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("claim_race_lost")
            connection.execute(
                """INSERT INTO pp_attempts (
                       attempt_id, effect_id, attempt_no, fence, worker_id, started_at
                   ) VALUES (?, ?, ?, ?, ?, ?)""",
                (self._new_id(), effect_id, attempt_no, fence, worker_id, now),
            )
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="EXECUTION_CLAIMED",
                from_state=EffectState.INTENDED,
                to_state=EffectState.EXECUTING,
                fence=fence,
                worker_id=worker_id,
                payload={"attempt_no": attempt_no, "lease_expires_at": expires},
            )
            return Claim(fence=fence, attempt_no=attempt_no)

    def get_effect(self, effect_id: str) -> EffectRecord:
        """Return the latest durable effect record without mutating its state."""

        with self.connection() as connection:
            return self._effect_record(self._effect_row(connection, effect_id))

    def renew_lease(self, effect_id: str, fence: int, *, ttl: float) -> bool:
        self._validate_ttl(ttl)
        now = self.clock.now()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return False
            current_expiry = row["lease_expires_at"]
            if (
                EffectState(row["state"]) is not EffectState.EXECUTING
                or int(row["fence"]) != fence
                or current_expiry is None
                or current_expiry <= now
            ):
                return False
            expires = max(float(current_expiry), now + ttl)
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET lease_expires_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'EXECUTING' AND fence = ?
                     AND lease_expires_at > ?""",
                (expires, now, effect_id, fence, now),
            )
            if cursor.rowcount == 1:
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=effect_id,
                    event_type="LEASE_RENEWED",
                    fence=fence,
                    worker_id=row["lease_owner"],
                    payload={"lease_expires_at": expires},
                )
                return True
            return False

    def complete(
        self,
        effect_id: str,
        fence: int,
        outcome: ExecutionOutcome,
    ) -> EffectRecord | ClaimDenial:
        now = self.clock.now()
        with self.transaction(failpoint_operation="complete") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.EXECUTING or int(row["fence"]) != fence:
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=effect_id,
                    event_type="STALE_COMPLETION_REJECTED",
                    fence=fence,
                    payload={"current_fence": row["fence"], "current_state": row["state"]},
                )
                return ClaimDenial("stale_fence_or_state")

            current_state = EffectState(row["state"])
            if outcome.kind is OutcomeKind.COMMITTED:
                target = EffectState.COMMITTED
            elif outcome.kind is OutcomeKind.FAILED:
                target = EffectState.FAILED
            elif outcome.kind is OutcomeKind.RETRY:
                target = (
                    EffectState.FAILED
                    if int(row["attempt_count"]) >= self.max_attempts
                    else EffectState.INTENDED
                )
            else:
                target = EffectState.UNKNOWN

            assert_transition_allowed(current_state, target)
            result_json = self._json_dumps(outcome.result)
            result_fingerprint = None
            if result_json is not None:
                result_fingerprint = hashlib.sha256(result_json.encode("utf-8")).hexdigest()
            settle_until = (
                now + self.settle_window_seconds if target is EffectState.UNKNOWN else None
            )
            not_before = outcome.not_before if target is EffectState.INTENDED else None
            if not_before is not None and (not math.isfinite(not_before) or not_before < now):
                raise ValueError("retry not_before must be finite and not in the past")
            terminal_at = now if target in {EffectState.COMMITTED, EffectState.FAILED} else None

            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = ?, result_fingerprint = ?, provider_ref = ?,
                       error_class = ?, error_detail = ?, not_before = ?, settle_until = ?,
                       lease_owner = NULL, lease_expires_at = NULL,
                       reconcile_owner = NULL, reconcile_lease_expires_at = NULL,
                       terminal_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'EXECUTING' AND fence = ?""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    outcome.provider_ref,
                    outcome.error_class,
                    outcome.error_detail,
                    not_before,
                    settle_until,
                    terminal_at,
                    now,
                    effect_id,
                    fence,
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("completion_race_lost")
            attempt_outcome = (
                "RETRY_EXHAUSTED"
                if outcome.kind is OutcomeKind.RETRY and target is EffectState.FAILED
                else outcome.kind.value
            )
            connection.execute(
                """UPDATE pp_attempts
                   SET ended_at = ?, outcome = ?, error_detail = ?
                   WHERE effect_id = ? AND fence = ? AND ended_at IS NULL""",
                (now, attempt_outcome, outcome.error_detail, effect_id, fence),
            )
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type=f"EXECUTION_{attempt_outcome}",
                from_state=current_state,
                to_state=target,
                fence=fence,
                worker_id=row["lease_owner"],
                payload={
                    "provider_ref": outcome.provider_ref,
                    "error_class": outcome.error_class,
                    "error_detail": outcome.error_detail,
                    "not_before": not_before,
                    "settle_until": settle_until,
                },
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            elif target is EffectState.FAILED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
            updated = self._effect_row(connection, effect_id)
            return self._effect_record(updated)

    def expire_leases(self, *, limit: int) -> int:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        now = self.clock.now()
        expired_count = 0
        with self.transaction(failpoint_operation="sweeper") as connection:
            rows = connection.execute(
                """SELECT * FROM pp_effects
                   WHERE state = 'EXECUTING' AND lease_expires_at <= ?
                   ORDER BY lease_expires_at, effect_id LIMIT ?""",
                (now, limit),
            ).fetchall()
            for row in rows:
                assert_transition_allowed(EffectState.EXECUTING, EffectState.UNKNOWN)
                old_fence = int(row["fence"])
                new_fence = old_fence + 1
                settle_until = now + self.settle_window_seconds
                cursor = connection.execute(
                    """UPDATE pp_effects
                       SET state = 'UNKNOWN', fence = ?, settle_until = ?,
                           lease_owner = NULL, lease_expires_at = NULL,
                           updated_at = ?, version = version + 1
                       WHERE effect_id = ? AND state = 'EXECUTING'
                         AND fence = ? AND lease_expires_at <= ?""",
                    (new_fence, settle_until, now, row["effect_id"], old_fence, now),
                )
                if cursor.rowcount != 1:
                    continue
                connection.execute(
                    """UPDATE pp_attempts
                       SET ended_at = ?, outcome = 'LEASE_EXPIRED'
                       WHERE effect_id = ? AND fence = ? AND ended_at IS NULL""",
                    (now, row["effect_id"], old_fence),
                )
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=row["effect_id"],
                    event_type="LEASE_EXPIRED",
                    from_state=EffectState.EXECUTING,
                    to_state=EffectState.UNKNOWN,
                    fence=new_fence,
                    worker_id=row["lease_owner"],
                    payload={"previous_fence": old_fence, "settle_until": settle_until},
                )
                expired_count += 1
        return expired_count

    def claim_reconcile(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        self._validate_ttl(ttl)
        self._require_text(worker_id, "worker_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="reconcile.claim") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.UNKNOWN:
                return ClaimDenial(f"effect_not_unknown:{row['state']}")
            lease_expiry = row["reconcile_lease_expires_at"]
            if lease_expiry is not None and lease_expiry > now:
                return ClaimDenial("reconcile_already_claimed")

            fence = int(row["fence"]) + 1
            expires = now + ttl
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET fence = ?, reconcile_owner = ?, reconcile_lease_expires_at = ?,
                       reconcile_attempts = reconcile_attempts + 1,
                       updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'UNKNOWN' AND fence = ?
                     AND (reconcile_lease_expires_at IS NULL
                          OR reconcile_lease_expires_at <= ?)""",
                (fence, worker_id, expires, now, effect_id, row["fence"], now),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("reconcile_claim_race_lost")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="RECONCILE_CLAIMED",
                fence=fence,
                worker_id=worker_id,
                payload={"lease_expires_at": expires},
            )
            return Claim(fence=fence, attempt_no=int(row["reconcile_attempts"]) + 1)

    def resolve_unknown(
        self,
        effect_id: str,
        reconcile_fence: int,
        resolution: ReconcileResolution,
    ) -> EffectRecord | ClaimDenial:
        now = self.clock.now()
        with self.transaction(failpoint_operation="reconcile.resolve") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if (
                EffectState(row["state"]) is not EffectState.UNKNOWN
                or int(row["fence"]) != reconcile_fence
                or row["reconcile_lease_expires_at"] is None
                or row["reconcile_lease_expires_at"] <= now
            ):
                return ClaimDenial("stale_reconcile_fence_or_lease")

            if resolution.kind is ReconcileKind.FAILED:
                raise InvalidState("FAILED is reserved for explicit operator resolution")
            if resolution.kind is ReconcileKind.COMMITTED:
                target = EffectState.COMMITTED
            elif resolution.kind is ReconcileKind.NOT_EXECUTED:
                if row["contract_class"] == "BLIND":
                    raise InvalidState("BLIND effects cannot be automatically retried")
                if row["settle_until"] is None or now < row["settle_until"]:
                    raise InvalidState(
                        "NOT_EXECUTED cannot be trusted before the settle window expires"
                    )
                target = EffectState.INTENDED
            elif (
                resolution.kind is ReconcileKind.NEEDS_HUMAN
                or int(row["reconcile_attempts"]) >= self.max_attempts
            ):
                target = EffectState.NEEDS_HUMAN
            else:
                target = EffectState.UNKNOWN

            if target is not EffectState.UNKNOWN:
                assert_transition_allowed(EffectState.UNKNOWN, target)
            result_json = self._json_dumps(resolution.result)
            result_fingerprint = (
                hashlib.sha256(result_json.encode("utf-8")).hexdigest()
                if result_json is not None
                else None
            )
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = COALESCE(?, result),
                       result_fingerprint = COALESCE(?, result_fingerprint),
                       provider_ref = COALESCE(?, provider_ref),
                       error_detail = ?, not_before = NULL,
                       settle_until = CASE WHEN ? = 'UNKNOWN' THEN settle_until ELSE NULL END,
                       reconcile_owner = NULL, reconcile_lease_expires_at = NULL,
                       terminal_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'UNKNOWN' AND fence = ?""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    resolution.provider_ref,
                    resolution.reason,
                    target.value,
                    now if target in {EffectState.COMMITTED, EffectState.FAILED} else None,
                    now,
                    effect_id,
                    reconcile_fence,
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("reconcile_resolution_race_lost")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type=f"RECONCILE_{resolution.kind.value}",
                from_state=(EffectState.UNKNOWN if target is not EffectState.UNKNOWN else None),
                to_state=(target if target is not EffectState.UNKNOWN else None),
                fence=reconcile_fence,
                worker_id=row["reconcile_owner"],
                payload={"reason": resolution.reason, "provider_ref": resolution.provider_ref},
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            updated = self._effect_row(connection, effect_id)
            return self._effect_record(updated)

    def operator_resolve(
        self,
        effect_id: str,
        *,
        resolution: ReconcileResolution,
        who: str,
        reason: str,
    ) -> EffectRecord:
        self._require_text(who, "who")
        self._require_text(reason, "reason")
        now = self.clock.now()
        targets = {
            ReconcileKind.COMMITTED: EffectState.COMMITTED,
            ReconcileKind.NOT_EXECUTED: EffectState.INTENDED,
            ReconcileKind.FAILED: EffectState.FAILED,
        }
        if resolution.kind not in targets:
            raise ValueError("Operator resolution must choose COMMITTED, NOT_EXECUTED, or FAILED")
        target = targets[resolution.kind]
        with self.transaction() as connection:
            row = self._effect_row(connection, effect_id)
            if EffectState(row["state"]) is not EffectState.NEEDS_HUMAN:
                raise InvalidState("Only NEEDS_HUMAN effects can be operator-resolved")
            if resolution.kind is ReconcileKind.STILL_UNKNOWN:
                raise ValueError("STILL_UNKNOWN is not an operator terminal resolution")
            if resolution.kind is ReconcileKind.NEEDS_HUMAN:
                raise ValueError("A NEEDS_HUMAN resolution does not resolve the effect")
            assert_transition_allowed(EffectState.NEEDS_HUMAN, target)
            result_json = self._json_dumps(resolution.result)
            result_fingerprint = (
                hashlib.sha256(result_json.encode("utf-8")).hexdigest()
                if result_json is not None
                else None
            )
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = COALESCE(?, result),
                       result_fingerprint = COALESCE(?, result_fingerprint),
                       provider_ref = COALESCE(?, provider_ref), error_detail = ?,
                       not_before = NULL, settle_until = NULL,
                       terminal_at = ?, updated_at = ?,
                       version = version + 1
                   WHERE effect_id = ? AND state = 'NEEDS_HUMAN'""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    resolution.provider_ref,
                    reason,
                    now if target in {EffectState.COMMITTED, EffectState.FAILED} else None,
                    now,
                    effect_id,
                ),
            )
            if cursor.rowcount != 1:
                raise InvalidState("Effect changed while applying operator resolution")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="OPERATOR_RESOLVED",
                from_state=EffectState.NEEDS_HUMAN,
                to_state=target,
                worker_id=who,
                payload={"reason": reason, "resolution": resolution.kind.value},
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            elif target is EffectState.FAILED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
            return self._effect_record(self._effect_row(connection, effect_id))

    def due_work(self, *, limit: int) -> Sequence[EffectRecord]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        now = self.clock.now()
        with self.connection() as connection:
            rows = connection.execute(
                """SELECT * FROM pp_effects
                   WHERE (state = 'INTENDED' AND (not_before IS NULL OR not_before <= ?))
                      OR (state = 'EXECUTING' AND lease_expires_at <= ?)
                      OR (state = 'UNKNOWN'
                          AND (reconcile_lease_expires_at IS NULL
                               OR reconcile_lease_expires_at <= ?))
                   ORDER BY updated_at, effect_id LIMIT ?""",
                (now, now, now, limit),
            ).fetchall()
            return tuple(self._effect_record(row) for row in rows)

    def finalize_budget(self, effect_id: str, outcome: OutcomeKind) -> None:
        """Finalize budget holds idempotently after a terminal provider outcome."""

        if outcome is OutcomeKind.COMMITTED:
            target_status = "CONSUMED"
        elif outcome is OutcomeKind.FAILED:
            target_status = "RELEASED"
        else:
            return
        with self.transaction() as connection:
            effect = self._effect_row(connection, effect_id)
            expected_state = (
                EffectState.COMMITTED if outcome is OutcomeKind.COMMITTED else EffectState.FAILED
            )
            if EffectState(effect["state"]) is not expected_state:
                raise InvalidState(
                    f"Budget outcome {outcome.value} does not match effect state {effect['state']}"
                )
            self._finalize_budget_rows(connection, effect_id, target_status)

    def verify_integrity(self) -> IntegrityReport:
        violations: list[str] = []
        with self.connection() as connection:
            # Referential integrity is enforced by backend foreign keys. The
            # portable checks below also detect orphan references in logical tables.

            orphan_attempts = connection.execute(
                """SELECT a.attempt_id FROM pp_attempts a
                   LEFT JOIN pp_effects e ON e.effect_id = a.effect_id
                   WHERE e.effect_id IS NULL"""
            ).fetchall()
            violations.extend(f"orphan_attempt:{row['attempt_id']}" for row in orphan_attempts)

            orphan_approvals = connection.execute(
                """SELECT a.approval_id FROM pp_approvals a
                   LEFT JOIN pp_effects e ON e.effect_id = a.effect_id
                   WHERE e.effect_id IS NULL"""
            ).fetchall()
            violations.extend(f"orphan_approval:{row['approval_id']}" for row in orphan_approvals)

            orphan_holds = connection.execute(
                """SELECT h.effect_id, h.budget_key FROM pp_budget_holds h
                   LEFT JOIN pp_effects e ON e.effect_id = h.effect_id
                   LEFT JOIN pp_budgets b
                     ON b.budget_key = h.budget_key AND b.window_start = h.window_start
                   WHERE e.effect_id IS NULL OR b.budget_key IS NULL"""
            ).fetchall()
            violations.extend(
                f"orphan_budget_hold:{row['effect_id']}:{row['budget_key']}" for row in orphan_holds
            )

            invalid_budgets = connection.execute(
                """SELECT budget_key, window_start, held, consumed, limit_amount
                   FROM pp_budgets
                   WHERE held < -1e-9 OR consumed < -1e-9
                      OR held + consumed > limit_amount + 1e-9"""
            ).fetchall()
            violations.extend(
                f"invalid_budget_totals:{row['budget_key']}:{row['window_start']}"
                for row in invalid_budgets
            )

            orphan_events = connection.execute(
                """SELECT e.event_id FROM pp_events e
                   LEFT JOIN pp_runs r ON r.run_id = e.run_id
                   LEFT JOIN pp_effects f ON f.effect_id = e.effect_id
                   WHERE r.run_id IS NULL OR (e.effect_id IS NOT NULL AND f.effect_id IS NULL)"""
            ).fetchall()
            violations.extend(f"orphan_event:{row['event_id']}" for row in orphan_events)

            effects = connection.execute("SELECT * FROM pp_effects ORDER BY effect_id").fetchall()
            for effect in effects:
                expected_effect_id = str(uuid5(PLUGPULL_NAMESPACE, effect["effect_key"]))
                if effect["effect_id"] != expected_effect_id:
                    violations.append(f"effect_id_key_mismatch:{effect['effect_id']}")
                events = connection.execute(
                    """SELECT * FROM pp_events WHERE effect_id = ?
                       AND to_state IS NOT NULL
                       ORDER BY event_id""",
                    (effect["effect_id"],),
                ).fetchall()
                previous: EffectState | None = None
                for event in events:
                    try:
                        source = (
                            EffectState(event["from_state"])
                            if event["from_state"] is not None
                            else None
                        )
                        target = EffectState(event["to_state"])
                    except ValueError:
                        violations.append(
                            f"invalid_event_state:{effect['effect_id']}:{event['event_id']}"
                        )
                        continue
                    if source is not previous:
                        violations.append(
                            f"event_path_discontinuity:{effect['effect_id']}:{event['event_id']}"
                        )
                    try:
                        assert_transition_allowed(source, target)
                    except ValueError:
                        violations.append(
                            f"illegal_transition:{effect['effect_id']}:{source}->{target}"
                        )
                    previous = target
                try:
                    current = EffectState(effect["state"])
                except ValueError:
                    violations.append(
                        f"invalid_effect_state:{effect['effect_id']}:{effect['state']}"
                    )
                    continue
                if previous is None:
                    violations.append(f"missing_state_events:{effect['effect_id']}")
                elif previous is not current:
                    violations.append(
                        f"state_event_mismatch:{effect['effect_id']}:{previous}->{current}"
                    )

            invalid_hold_states = connection.execute(
                """SELECT effect_id, budget_key, status FROM pp_budget_holds
                   WHERE status NOT IN ('HELD', 'CONSUMED', 'RELEASED')"""
            ).fetchall()
            violations.extend(
                f"invalid_budget_hold_status:{row['effect_id']}:{row['budget_key']}:{row['status']}"
                for row in invalid_hold_states
            )

            budget_rows = connection.execute(
                """SELECT b.budget_key, b.window_start, b.held, b.consumed,
                          COALESCE(SUM(CASE WHEN h.status = 'HELD' THEN h.amount ELSE 0 END), 0)
                              AS expected_held,
                          COALESCE(SUM(CASE WHEN h.status = 'CONSUMED' THEN h.amount ELSE 0 END), 0)
                              AS expected_consumed
                   FROM pp_budgets b
                   LEFT JOIN pp_budget_holds h
                     ON h.budget_key = b.budget_key AND h.window_start = b.window_start
                   GROUP BY b.budget_key, b.window_start"""
            ).fetchall()
            for row in budget_rows:
                if not math.isclose(row["held"], row["expected_held"], abs_tol=1e-9):
                    violations.append(
                        f"budget_held_mismatch:{row['budget_key']}:{row['window_start']}"
                    )
                if not math.isclose(row["consumed"], row["expected_consumed"], abs_tol=1e-9):
                    violations.append(
                        f"budget_consumed_mismatch:{row['budget_key']}:{row['window_start']}"
                    )

            bad_attempt_counts = connection.execute(
                """SELECT f.effect_id, f.attempt_count, COUNT(a.attempt_id) AS attempts
                   FROM pp_effects f LEFT JOIN pp_attempts a ON a.effect_id = f.effect_id
                   GROUP BY f.effect_id HAVING f.attempt_count != COUNT(a.attempt_id)"""
            ).fetchall()
            violations.extend(
                (
                    f"attempt_count_mismatch:{row['effect_id']}:"
                    f"{row['attempt_count']}:{row['attempts']}"
                )
                for row in bad_attempt_counts
            )

            bad_attempt_sequences = connection.execute(
                """SELECT effect_id, COUNT(*) AS attempts,
                          MIN(attempt_no) AS min_attempt, MAX(attempt_no) AS max_attempt
                   FROM pp_attempts GROUP BY effect_id
                   HAVING MIN(attempt_no) != 1 OR MAX(attempt_no) != COUNT(*)"""
            ).fetchall()
            violations.extend(
                f"attempt_sequence_gap:{row['effect_id']}:{row['attempts']}"
                for row in bad_attempt_sequences
            )

            stale_open_attempts = connection.execute(
                """SELECT a.effect_id, a.fence, e.state, e.fence AS current_fence
                   FROM pp_attempts a JOIN pp_effects e ON e.effect_id = a.effect_id
                   WHERE a.ended_at IS NULL
                     AND (e.state != 'EXECUTING' OR e.fence != a.fence)"""
            ).fetchall()
            violations.extend(
                f"stale_open_attempt:{row['effect_id']}:{row['fence']}"
                for row in stale_open_attempts
            )

            non_monotonic_fences = connection.execute(
                """SELECT newer.effect_id, newer.attempt_no
                   FROM pp_attempts newer
                   JOIN pp_attempts older
                     ON older.effect_id = newer.effect_id
                    AND older.attempt_no < newer.attempt_no
                   WHERE newer.fence <= older.fence"""
            ).fetchall()
            violations.extend(
                f"non_monotonic_attempt_fence:{row['effect_id']}:{row['attempt_no']}"
                for row in non_monotonic_fences
            )

        return IntegrityReport(ok=not violations, violations=tuple(violations))

    @staticmethod
    def _run_record(row: Any) -> RunRecord:
        return RunRecord(
            run_id=row["run_id"],
            status=RunStatus(row["status"]),
            input_fingerprint=row["input_fingerprint"],
        )

    @staticmethod
    def _effect_record(row: Any) -> EffectRecord:
        return EffectRecord(
            effect_id=row["effect_id"],
            effect_key=row["effect_key"],
            run_id=row["run_id"],
            state=EffectState(row["state"]),
            version=int(row["version"]),
            fence=int(row["fence"]),
            attempt_count=int(row["attempt_count"]),
        )

    @staticmethod
    def _approval_record(row: Any) -> ApprovalRecord:
        return ApprovalRecord(
            approval_id=row["approval_id"],
            effect_id=row["effect_id"],
            args_fingerprint=row["args_fingerprint"],
            policy_version=row["policy_version"],
            status=ApprovalStatus(row["status"]),
            expires_at=row["expires_at"],
        )

    @staticmethod
    def _effect_row(connection: Any, effect_id: str) -> Any:
        row = cast(
            Any | None,
            connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone(),
        )
        if row is None:
            raise EffectNotFound(f"Effect {effect_id!r} does not exist")
        return row

    def _event(
        self,
        connection: Any,
        *,
        run_id: str,
        event_type: str,
        effect_id: str | None = None,
        from_state: EffectState | None = None,
        to_state: EffectState | None = None,
        fence: int | None = None,
        worker_id: str | None = None,
        payload: Any = None,
    ) -> None:
        connection.execute(
            """INSERT INTO pp_events (
                   ts, run_id, effect_id, type, from_state, to_state,
                   fence, worker_id, payload
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                self.clock.now(),
                run_id,
                effect_id,
                event_type,
                from_state.value if from_state is not None else None,
                to_state.value if to_state is not None else None,
                fence,
                worker_id,
                self._json_dumps(payload),
            ),
        )

    def _transition(
        self,
        connection: Any,
        row: Any,
        target: EffectState,
        *,
        event_type: str,
        payload: Any,
        now: float,
    ) -> None:
        source = EffectState(row["state"])
        assert_transition_allowed(source, target)
        cursor = connection.execute(
            """UPDATE pp_effects
               SET state = ?, updated_at = ?, version = version + 1,
                   terminal_at = CASE
                       WHEN ? IN ('COMMITTED', 'FAILED', 'DENIED', 'COMPENSATED', 'ABANDONED')
                       THEN ? ELSE NULL END
               WHERE effect_id = ? AND state = ? AND version = ?""",
            (target.value, now, target.value, now, row["effect_id"], source.value, row["version"]),
        )
        if cursor.rowcount != 1:
            raise InvalidState("Effect changed while applying transition")
        self._event(
            connection,
            run_id=row["run_id"],
            effect_id=row["effect_id"],
            event_type=event_type,
            from_state=source,
            to_state=target,
            fence=row["fence"],
            payload=payload,
        )

    def _reserve_budget(
        self,
        connection: Any,
        effect_id: str,
        request: BudgetRequest,
    ) -> None:
        connection.execute(
            """INSERT INTO pp_budgets (budget_key, window_start, limit_amount)
               VALUES (?, ?, ?) ON CONFLICT(budget_key, window_start) DO NOTHING""",
            (request.budget_key, request.window_start, request.limit_amount),
        )
        budget = connection.execute(
            """SELECT * FROM pp_budgets
               WHERE budget_key = ? AND window_start = ?""",
            (request.budget_key, request.window_start),
        ).fetchone()
        assert budget is not None
        if not math.isclose(budget["limit_amount"], request.limit_amount, abs_tol=1e-9):
            raise ValueError("A budget window cannot be reused with a different limit")
        cursor = connection.execute(
            """UPDATE pp_budgets SET held = held + ?
               WHERE budget_key = ? AND window_start = ?
                 AND held + consumed + ? <= limit_amount + 1e-9""",
            (request.amount, request.budget_key, request.window_start, request.amount),
        )
        if cursor.rowcount != 1:
            raise BudgetExceeded(
                f"Budget {request.budget_key!r} would exceed limit {request.limit_amount}"
            )
        connection.execute(
            """INSERT INTO pp_budget_holds (
                   effect_id, budget_key, window_start, amount, status
               ) VALUES (?, ?, ?, ?, 'HELD')""",
            (effect_id, request.budget_key, request.window_start, request.amount),
        )

    def _finalize_budget_rows(
        self,
        connection: Any,
        effect_id: str,
        target_status: str,
    ) -> None:
        if target_status not in {"CONSUMED", "RELEASED"}:
            raise ValueError("target_status must be CONSUMED or RELEASED")
        holds = connection.execute(
            """SELECT * FROM pp_budget_holds
               WHERE effect_id = ? AND status = 'HELD'
               ORDER BY budget_key, window_start""",
            (effect_id,),
        ).fetchall()
        finalized_count = 0
        for hold in holds:
            # Claim the hold before adjusting the aggregate budget row. This is
            # the idempotency boundary when two PostgreSQL transactions finalize
            # the same effect concurrently. A loser observes rowcount=0.
            claimed = connection.execute(
                """UPDATE pp_budget_holds SET status = ?
                   WHERE effect_id = ? AND budget_key = ? AND status = 'HELD'""",
                (target_status, effect_id, hold["budget_key"]),
            )
            if claimed.rowcount != 1:
                continue
            if target_status == "CONSUMED":
                cursor = connection.execute(
                    """UPDATE pp_budgets
                       SET held = held - ?, consumed = consumed + ?
                       WHERE budget_key = ? AND window_start = ? AND held >= ?""",
                    (
                        hold["amount"],
                        hold["amount"],
                        hold["budget_key"],
                        hold["window_start"],
                        hold["amount"],
                    ),
                )
            else:
                cursor = connection.execute(
                    """UPDATE pp_budgets SET held = held - ?
                       WHERE budget_key = ? AND window_start = ? AND held >= ?""",
                    (
                        hold["amount"],
                        hold["budget_key"],
                        hold["window_start"],
                        hold["amount"],
                    ),
                )
            if cursor.rowcount != 1:
                raise InvalidState("Budget row disappeared while finalizing a hold")
            finalized_count += 1
        if finalized_count:
            effect = self._effect_row(connection, effect_id)
            self._event(
                connection,
                run_id=effect["run_id"],
                effect_id=effect_id,
                event_type=f"BUDGET_{target_status}",
                payload={"hold_count": finalized_count},
            )

    @staticmethod
    def _json_dumps(value: Any) -> str | None:
        if value is None:
            return None
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )

    @staticmethod
    def _new_id() -> str:
        # Attempt IDs are physical-attempt identifiers, not idempotency keys.
        return str(uuid4())

    @staticmethod
    def _require_text(value: str, label: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{label} must be a non-empty string")

    @classmethod
    def _validate_effect_spec(cls, effect: EffectSpec) -> None:
        for value, label in (
            (effect.effect_key, "effect_key"),
            (effect.run_id, "run_id"),
            (effect.scope_path, "scope_path"),
            (effect.tool, "tool"),
            (effect.tool_version, "tool_version"),
            (effect.key_material_hash, "key_material_hash"),
            (effect.args_fingerprint, "args_fingerprint"),
        ):
            cls._require_text(value, label)

    @classmethod
    def _validate_budget_requests(cls, requests: Sequence[BudgetRequest]) -> None:
        seen: set[str] = set()
        for request in requests:
            cls._require_text(request.budget_key, "budget_key")
            if request.budget_key in seen:
                raise ValueError("Only one budget request per budget_key is allowed per effect")
            seen.add(request.budget_key)
            numeric = (request.amount, request.window_start, request.limit_amount)
            if not all(math.isfinite(value) for value in numeric):
                raise ValueError("Budget values must be finite")
            if request.amount < 0 or request.limit_amount < 0:
                raise ValueError("Budget amount and limit must be non-negative")
            if request.amount > request.limit_amount:
                raise BudgetExceeded("A single budget request exceeds its limit")

    @staticmethod
    def _validate_ttl(ttl: float) -> None:
        if isinstance(ttl, bool) or not math.isfinite(ttl) or ttl <= 0:
            raise ValueError("ttl must be finite and greater than zero")
