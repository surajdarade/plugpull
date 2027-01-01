"""Child worker for PlugPull's crash-point and reconciliation matrix."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    Claim,
    ClaimDenial,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.harness.worker import (
    _await_controller_kill,
    _effect_spec,
    _emit,
    _is_tcp_disconnect,
    _payload,
    _request_json,
    _stable_keys,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage

_CRASH_POINTS = {
    "before_dispatch",
    "after_commit_before_response",
    "after_response_before_completion",
    "during_completion_persistence",
    "after_completion_commit",
}


def _initial(
    *,
    oracle_url: str,
    logical_id: str,
    database: Path,
    lease_ttl: float,
    crash_point: str,
    writer_coordination: str,
) -> None:
    storage: SQLiteStorage | None = None
    try:
        storage = SQLiteStorage(
            database,
            settle_window_seconds=0.05,
            writer_coordination=writer_coordination,  # type: ignore[arg-type]
        )
        storage.initialize()
        runtime = EffectRuntime(
            storage,
            worker_id="fault-matrix-worker",
            lease_ttl=lease_ttl,
        )
        spec = _effect_spec(logical_id)
        effect = runtime.prepare(
            spec,
            # The matrix focuses on execution recovery, not approval behavior.
            PolicyDecision(PolicyDecisionKind.ALLOW, "fault-matrix-policy-v1"),
            input_fingerprint=spec.args_fingerprint,
        )
        claim = runtime.claim(effect.effect_id)
        if isinstance(claim, ClaimDenial):
            raise RuntimeError(f"Could not claim matrix effect: {claim.reason}")
        if not isinstance(claim, Claim):
            raise TypeError("Storage returned an unsupported execution claim")

        _emit(
            "stage",
            stage="execution_claimed",
            logical_id=logical_id,
            effect_id=effect.effect_id,
            initial_state=effect.state.value,
            claimed_state=EffectState.EXECUTING.value,
            fence=claim.fence,
            crash_point=crash_point,
        )

        if crash_point == "before_dispatch":
            _emit(
                "crash_point",
                stage=crash_point,
                logical_id=logical_id,
                effect_id=effect.effect_id,
                fence=claim.fence,
                provider_dispatch_started=False,
            )
            _await_controller_kill()
            return

        marker_by_crash_point = {
            "after_commit_before_response": "drop_response_after_commit",
            "after_response_before_completion": "forward_response_then_pause",
            "during_completion_persistence": "forward_response",
            "after_completion_commit": "forward_response",
        }
        headers = {
            "X-PP-Transport-Fault": marker_by_crash_point[crash_point],
            "Idempotency-Key": _stable_keys(logical_id)[0],
        }
        try:
            status, response, _ = _request_json(
                "POST",
                f"{oracle_url.rstrip('/')}/refunds",
                payload=_payload(logical_id),
                headers=headers,
            )
        except OSError as exc:
            if crash_point != "after_commit_before_response" or not _is_tcp_disconnect(exc):
                raise
            _emit(
                "crash_point",
                stage=crash_point,
                logical_id=logical_id,
                effect_id=effect.effect_id,
                fence=claim.fence,
                transport_outcome="tcp_connection_reset",
                provider_response_received=False,
            )
            _await_controller_kill()
            return

        if not 200 <= status < 300:
            raise RuntimeError(f"Provider request failed: HTTP {status}, response={response!r}")

        provider_ref = response.get("effect_id")
        if not isinstance(provider_ref, str) or not provider_ref.strip():
            result_body = response.get("result")
            provider_ref = (
                result_body.get("provider_effect_id") if isinstance(result_body, dict) else None
            )
        if not isinstance(provider_ref, str) or not provider_ref.strip():
            raise RuntimeError("Oracle response did not contain a provider effect identifier")

        _emit(
            "stage",
            stage="provider_response_received",
            logical_id=logical_id,
            effect_id=effect.effect_id,
            fence=claim.fence,
            http_status=status,
            provider_effect_id=provider_ref,
            crash_point=crash_point,
        )

        if crash_point == "after_response_before_completion":
            _emit(
                "crash_point",
                stage=crash_point,
                logical_id=logical_id,
                effect_id=effect.effect_id,
                fence=claim.fence,
                provider_response_received=True,
                http_status=status,
                provider_effect_id=provider_ref,
            )
            _await_controller_kill()
            return

        completed = runtime.complete(
            effect.effect_id,
            claim.fence,
            ExecutionOutcome(
                OutcomeKind.COMMITTED,
                result=response,
                provider_ref=provider_ref,
            ),
        )
        if isinstance(completed, ClaimDenial):
            raise RuntimeError(f"Completion was rejected: {completed.reason}")
        _emit(
            "completed",
            phase="initial",
            crash_point=crash_point,
            local_state=completed.state.value,
            effect_id=completed.effect_id,
            provider_effect_id=provider_ref,
        )
    finally:
        if storage is not None:
            storage.close()


def _normalise_lookup(status: int, body: dict[str, Any]) -> dict[str, Any]:
    if status == 200:
        return body
    if status == 501:
        detail = body.get("detail")
        if isinstance(detail, dict) and detail.get("status") == "UNSUPPORTED":
            return detail
    return {
        "status": "HTTP_ERROR",
        "lookup_supported": False,
        "effects": [],
        "http_status": status,
    }


def _recover(
    *,
    oracle_url: str,
    logical_id: str,
    database: Path,
    lease_ttl: float,
    writer_coordination: str,
) -> None:
    storage: SQLiteStorage | None = None
    try:
        storage = SQLiteStorage(
            database,
            settle_window_seconds=0.05,
            writer_coordination=writer_coordination,  # type: ignore[arg-type]
        )
        storage.initialize()
        runtime = EffectRuntime(
            storage,
            worker_id="fault-matrix-restarted-worker",
            lease_ttl=lease_ttl,
        )
        spec = _effect_spec(logical_id)
        current = runtime.prepare(
            spec,
            PolicyDecision(PolicyDecisionKind.ALLOW, "fault-matrix-policy-v1"),
            input_fingerprint=spec.args_fingerprint,
        )

        deadline = time.monotonic() + max(lease_ttl * 5, 1.0)
        expired_leases = 0
        while current.state is EffectState.EXECUTING and time.monotonic() < deadline:
            expired_leases += runtime.expire_stale_executions(limit=100)
            current = storage.record_intent(spec).effect
            if current.state is EffectState.EXECUTING:
                time.sleep(0.01)

        trace: list[dict[str, Any]] = [
            {
                "event": "lease_recovery",
                "state_after_lease_recovery": current.state.value,
                "expired_lease_count": expired_leases,
            }
        ]
        lookup_http_status: int | None = None
        lookup_observation: dict[str, Any] | None = None
        resolution_reason: str | None = None

        if current.state is EffectState.UNKNOWN:
            query = urlencode({"logical_id": logical_id})
            lookup_url = f"{oracle_url.rstrip('/')}/lookup?{query}"
            trace.append(
                {
                    "event": "provider_lookup_started",
                    "method": "GET",
                    "logical_id": logical_id,
                    "local_effect_id": current.effect_id,
                    "local_state": current.state.value,
                }
            )
            lookup_http_status, body, _ = _request_json("GET", lookup_url)
            normalized_lookup = _normalise_lookup(lookup_http_status, body)
            lookup_observation = normalized_lookup
            effects = normalized_lookup.get("effects")
            effect_count = len(effects) if isinstance(effects, list) else 0
            trace.append(
                {
                    "event": "provider_lookup_completed",
                    "http_status": lookup_http_status,
                    "lookup_status": lookup_observation.get("status"),
                    "lookup_supported": lookup_observation.get("lookup_supported"),
                    "consistency": lookup_observation.get("consistency"),
                    "visible_effect_count": effect_count,
                    "provider_effect_ids": [
                        item.get("effect_id")
                        for item in effects
                        if isinstance(item, dict) and isinstance(item.get("effect_id"), str)
                    ]
                    if isinstance(effects, list)
                    else [],
                }
            )
            resolved = runtime.reconcile_lookup(
                current.effect_id,
                normalized_lookup,
                expected_logical_id=logical_id,
                reconcile_ttl=5.0,
            )
            if isinstance(resolved, ClaimDenial):
                raise RuntimeError(f"Reconciliation was rejected: {resolved.reason}")
            current = resolved
            resolution_reason = (
                "Provider lookup found one committed effect."
                if current.state is EffectState.COMMITTED
                else "Provider lookup was inconclusive; automatic retry is prohibited."
            )
            trace.append(
                {
                    "event": "reconciliation_completed",
                    "from_state": EffectState.UNKNOWN.value,
                    "to_state": current.state.value,
                    "resolution_reason": resolution_reason,
                }
            )
        elif current.state is EffectState.COMMITTED:
            trace.append(
                {
                    "event": "reconciliation_skipped",
                    "reason": "Local durable state was already COMMITTED after restart.",
                }
            )
        else:
            raise RuntimeError(
                f"Expected UNKNOWN or COMMITTED after lease recovery; got {current.state.value}"
            )

        storage_events = storage.events_for_effect(current.effect_id)
        _emit(
            "completed",
            phase="recover",
            logical_id=logical_id,
            effect_id=current.effect_id,
            local_state=current.state.value,
            lookup_http_status=lookup_http_status,
            lookup_observation=lookup_observation,
            resolution_reason=resolution_reason,
            reconciliation_trace=trace,
            storage_events=storage_events,
        )

    finally:
        if storage is not None:
            storage.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="PlugPull fault-matrix child worker")
    parser.add_argument("--phase", choices=("initial", "recover"), required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--logical-id", required=True)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--lease-ttl", type=float, default=0.2)
    parser.add_argument(
        "--writer-coordination",
        choices=("sqlite_native", "dedicated_queue"),
        default="sqlite_native",
    )
    parser.add_argument(
        "--crash-point",
        choices=tuple(sorted(_CRASH_POINTS)),
        default="before_dispatch",
    )
    args = parser.parse_args(argv)

    if args.lease_ttl <= 0:
        parser.error("--lease-ttl must be positive")
    if args.phase == "initial":
        _initial(
            oracle_url=args.oracle_url,
            logical_id=args.logical_id,
            database=args.database,
            lease_ttl=args.lease_ttl,
            crash_point=args.crash_point,
            writer_coordination=args.writer_coordination,
        )
    else:
        _recover(
            oracle_url=args.oracle_url,
            logical_id=args.logical_id,
            database=args.database,
            lease_ttl=args.lease_ttl,
            writer_coordination=args.writer_coordination,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
