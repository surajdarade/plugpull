"""Backend-neutral atomic storage contract.

Implementations must make each operation atomic with its corresponding journal
event(s). They return domain objects, never backend-specific raw rows.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from plugpull.core.types import (
    ApprovalRecord,
    BudgetRequest,
    Claim,
    ClaimDenial,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    IntegrityReport,
    OutcomeKind,
    PolicyDecision,
    ReconcileResolution,
    RecordIntentResult,
    RunRecord,
)


class Storage(Protocol):
    """Atomic persistence operations required by the PlugPull runtime."""

    def begin_run(self, run_id: str, input_fingerprint: str | None = None) -> RunRecord:
        """Idempotently admit a run and durably record its input fingerprint."""
        ...

    def record_intent(
        self,
        effect: EffectSpec,
        budget_requests: Sequence[BudgetRequest] = (),
    ) -> RecordIntentResult:
        """Insert intent and reserve budgets atomically; raise on argument conflict."""
        ...

    def record_policy_decision(self, effect_id: str, decision: PolicyDecision) -> PolicyDecision:
        """Persist a first-wins policy decision and return the stored decision."""
        ...

    def prepare_effect(
        self,
        effect: EffectSpec,
        decision: PolicyDecision,
        *,
        input_fingerprint: str | None = None,
    ) -> EffectRecord:
        """Atomically admit a run, record intent, and persist the first policy decision."""
        ...

    def request_approval(
        self,
        effect_id: str,
        *,
        expires_at: float | None,
    ) -> ApprovalRecord:
        """Create or return the durable approval request for an effect."""
        ...

    def decide_approval(
        self,
        approval_id: str,
        *,
        granted: bool,
        who: str,
        reason: str | None = None,
    ) -> ApprovalRecord:
        """Record a durable human approval decision."""
        ...

    def get_effect(self, effect_id: str) -> EffectRecord:
        """Read the current durable record for an effect."""
        ...

    def claim_execution(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        """Atomically claim an intended effect, increment its fence and create an attempt."""
        ...

    def renew_lease(self, effect_id: str, fence: int, *, ttl: float) -> bool:
        """Renew a lease only when the current state and fence match."""
        ...

    def complete(
        self,
        effect_id: str,
        fence: int,
        outcome: ExecutionOutcome,
    ) -> EffectRecord | ClaimDenial:
        """Complete an attempt with a compare-and-set on its current fence."""
        ...

    def expire_leases(self, *, limit: int) -> int:
        """Move expired executions to UNKNOWN and invalidate their fences."""
        ...

    def claim_reconcile(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        """Claim exclusive reconciliation ownership for an UNKNOWN effect."""
        ...

    def resolve_unknown(
        self,
        effect_id: str,
        reconcile_fence: int,
        resolution: ReconcileResolution,
    ) -> EffectRecord | ClaimDenial:
        """Resolve an UNKNOWN effect under its reconciliation fence."""
        ...

    def operator_resolve(
        self,
        effect_id: str,
        *,
        resolution: ReconcileResolution,
        who: str,
        reason: str,
    ) -> EffectRecord:
        """Record an explicit human resolution of an effect requiring intervention."""
        ...

    def due_work(self, *, limit: int) -> Sequence[EffectRecord]:
        """Return effects due for retry, reconciliation, or lease expiry."""
        ...

    def finalize_budget(self, effect_id: str, outcome: OutcomeKind) -> None:
        """Consume or release budget holds idempotently for an effect outcome."""
        ...

    def verify_integrity(self) -> IntegrityReport:
        """Check legal state paths, journal consistency, references, and budgets."""
        ...
