"""Small framework-independent reference runtime for durable effect execution.

This layer deliberately orchestrates the backend-neutral ``Storage`` protocol;
provider transports, policy evaluation, and agent frameworks remain adapters at
its edge. It does not promise exactly-once delivery.
"""

from __future__ import annotations

import math
from typing import Any

from plugpull.core.state_machine import EffectState
from plugpull.core.storage import Storage
from plugpull.core.types import (
    Claim,
    ClaimDenial,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    PolicyDecision,
    ReconcileKind,
    ReconcileResolution,
)


class EffectRuntime:
    """Coordinate durable intent, execution claims, and conservative recovery."""

    def __init__(self, storage: Storage, *, worker_id: str, lease_ttl: float = 30.0) -> None:
        if not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        if isinstance(lease_ttl, bool) or not math.isfinite(lease_ttl) or lease_ttl <= 0:
            raise ValueError("lease_ttl must be finite and positive")
        self.storage = storage
        self.worker_id = worker_id
        self.lease_ttl = lease_ttl

    def prepare(
        self,
        effect: EffectSpec,
        policy: PolicyDecision,
        *,
        input_fingerprint: str | None = None,
    ) -> EffectRecord:
        """Durably admit the run, idempotently record intent, and persist policy.

        Run admission, intent creation, and first-wins policy persistence are
        committed through one atomic Storage operation. Repeating this method
        after a process restart returns the current durable effect.
        """

        return self.storage.prepare_effect(
            effect,
            policy,
            input_fingerprint=input_fingerprint,
        )

    def get_effect(self, effect_id: str) -> EffectRecord:
        """Read the latest durable state for an effect."""

        return self.storage.get_effect(effect_id)

    def claim(self, effect_id: str) -> Claim | ClaimDenial:
        """Acquire the next fenced execution attempt for an INTENDED effect."""

        return self.storage.claim_execution(effect_id, self.worker_id, ttl=self.lease_ttl)

    def renew_lease(self, effect_id: str, fence: int) -> bool:
        """Renew an active execution lease under its current fence.

        The runtime always uses its configured lease TTL so callers cannot
        accidentally renew a claim with a different duration.
        """

        return self.storage.renew_lease(effect_id, fence, ttl=self.lease_ttl)

    def complete(
        self, effect_id: str, fence: int, outcome: ExecutionOutcome
    ) -> EffectRecord | ClaimDenial:
        """Persist a provider outcome under the execution fence."""

        return self.storage.complete(effect_id, fence, outcome)

    def expire_stale_executions(self, *, limit: int = 100) -> int:
        """Move expired worker leases to UNKNOWN, invalidating old fences."""

        return self.storage.expire_leases(limit=limit)

    def reconcile_lookup(
        self,
        effect_id: str,
        lookup: dict[str, Any],
        *,
        expected_logical_id: str | None = None,
        reconcile_ttl: float = 10.0,
    ) -> EffectRecord | ClaimDenial:
        """Resolve an UNKNOWN effect using an independent provider lookup.

        A single committed provider record is sufficient to resolve COMMITTED.
        Missing, unsupported, malformed, partial, or duplicate observations fail
        closed to NEEDS_HUMAN. This initial runtime intentionally does not infer
        safe retries from NOT_FOUND; provider consistency and settlement policies
        require a provider-specific contract.
        """

        if (
            isinstance(reconcile_ttl, bool)
            or not math.isfinite(reconcile_ttl)
            or reconcile_ttl <= 0
        ):
            raise ValueError("reconcile_ttl must be finite and positive")

        claim = self.storage.claim_reconcile(
            effect_id,
            f"{self.worker_id}:reconciler",
            ttl=reconcile_ttl,
        )
        if isinstance(claim, ClaimDenial):
            return claim
        if not isinstance(claim, Claim):
            raise TypeError("Storage returned an unsupported reconciliation claim")

        status = lookup.get("status")
        effects = lookup.get("effects")
        if status == "FOUND" and isinstance(effects, list) and len(effects) == 1:
            item = effects[0]
            provider_ref = item.get("effect_id") if isinstance(item, dict) else None
            logical_id_matches = expected_logical_id is None or (
                isinstance(item, dict) and item.get("logical_id") == expected_logical_id
            )
            if (
                isinstance(item, dict)
                and item.get("status") == "COMMITTED"
                and isinstance(provider_ref, str)
                and bool(provider_ref.strip())
                and logical_id_matches
            ):
                resolution = ReconcileResolution(
                    ReconcileKind.COMMITTED,
                    result=item,
                    provider_ref=provider_ref,
                    reason="Independent provider lookup found one committed effect.",
                )
            else:
                resolution = ReconcileResolution(
                    ReconcileKind.NEEDS_HUMAN,
                    reason="Provider lookup did not return one fully committed effect.",
                )
        else:
            resolution = ReconcileResolution(
                ReconcileKind.NEEDS_HUMAN,
                reason="Provider lookup was inconclusive or returned multiple effects.",
            )
        return self.storage.resolve_unknown(effect_id, claim.fence, resolution)

    @staticmethod
    def is_terminal(effect: EffectRecord) -> bool:
        """Whether an effect is in a terminal state for this reference workflow."""

        return effect.state in {
            EffectState.COMMITTED,
            EffectState.FAILED,
            EffectState.DENIED,
            EffectState.NEEDS_HUMAN,
            EffectState.COMPENSATED,
            EffectState.ABANDONED,
        }
