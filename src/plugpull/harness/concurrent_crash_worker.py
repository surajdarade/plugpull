"""Competing workers for the concurrent crash-recovery benchmark.

The designated winner asks the independent Oracle to commit the refund and
return its simulated client-kill response. It then terminates with os._exit
before ManagedTool can persist completion. Other workers wait on the same
business effect and continue only after the controller reconciles it.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    ContractClass,
    JSONValue,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.integrations import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage

CRASH_EXIT_CODE = 86


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True) + "\n", encoding="utf-8")


def _wait_for_file(path: Path, timeout: float, description: str) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {description}: {path}")
        time.sleep(0.005)


def _request_json(method: str, url: str, *, timeout: float) -> dict[str, Any]:
    request = Request(url, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except (HTTPError, URLError, OSError) as exc:
        raise RuntimeError(f"Oracle request failed: {type(exc).__name__}") from exc

    with response:
        decoded = json.loads(response.read())

    if not isinstance(decoded, dict):
        raise RuntimeError("Oracle returned a non-object JSON response")

    return decoded


def _provider_call(
    *,
    endpoint: str,
    payload: dict[str, Any],
    idempotency_key: str,
    logical_id: str,
    worker_id: str,
    oracle_url: str,
    http_timeout: float,
    crash_on_commit: bool,
    provider_started_file: Path,
    crash_observed_file: Path,
    provider_start_delay: float,
) -> dict[str, Any]:
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": idempotency_key,
        "X-PP-Worker-ID": worker_id,
        "X-PP-Benchmark": "concurrent-crash-recovery-v1",
    }

    if crash_on_commit:
        # The marker is written while the winner still holds the EXECUTING
        # lease. The controller releases competitors before this provider call.
        provider_started_file.parent.mkdir(parents=True, exist_ok=True)
        provider_started_file.write_text(f"{worker_id}\n", encoding="utf-8")
        time.sleep(provider_start_delay)
        headers["X-PP-Fault"] = "kill_client_after_commit"

    request = Request(
        f"{oracle_url.rstrip('/')}/{endpoint}",
        data=json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        headers=headers,
        method="POST",
    )

    try:
        response = urlopen(request, timeout=http_timeout)
    except HTTPError as exc:
        raw = exc.read()

        try:
            decoded = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            decoded = {}

        if (
            crash_on_commit
            and exc.code == 599
            and isinstance(decoded, dict)
            and decoded.get("effect_committed") is True
        ):
            _write_json(
                crash_observed_file,
                {
                    "worker_id": worker_id,
                    "http_status": exc.code,
                    "effect_committed": True,
                    "request_id": decoded.get("request_id"),
                    "provider_effect_id": decoded.get("effect_id"),
                    "logical_id": decoded.get("logical_id", logical_id),
                },
            )
            os.write(
                2,
                b"PLUGPULL_CONCURRENT_CRASH: provider committed; terminating winning worker\n",
            )
            os._exit(CRASH_EXIT_CODE)

        raise RuntimeError(f"Oracle provider request returned HTTP {exc.code}") from exc

    except (URLError, OSError) as exc:
        raise RuntimeError(f"Oracle provider request failed: {type(exc).__name__}") from exc

    with response:
        status = int(response.status)
        decoded = json.loads(response.read())

    if crash_on_commit:
        raise RuntimeError(
            f"Oracle did not trigger the expected post-commit client termination (HTTP {status})"
        )

    if not 200 <= status < 300 or not isinstance(decoded, dict):
        raise RuntimeError(f"Oracle provider returned HTTP {status}")

    result = decoded.get("result")
    if not isinstance(result, dict):
        raise RuntimeError("Oracle provider response omitted its result object")

    return result


def _provider_reference(value: JSONValue) -> str | None:
    """Extract a string provider reference from a JSON value."""
    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def _run_step(
    *,
    runtime: EffectRuntime,
    endpoint: str,
    step_name: str,
    tool_name: str,
    scope_path: str,
    run_id: str,
    effect_key: str,
    arguments: dict[str, Any],
    worker_id: str,
    oracle_url: str,
    http_timeout: float,
    step_timeout: float,
    crash_on_commit: bool,
    provider_started_file: Path,
    crash_observed_file: Path,
    provider_start_delay: float,
) -> dict[str, Any]:
    def provider_call(_arguments: Any, context: Any) -> dict[str, Any]:
        payload = dict(arguments)
        payload["logical_id"] = context.logical_id

        return _provider_call(
            endpoint=endpoint,
            payload=payload,
            idempotency_key=context.idempotency_key,
            logical_id=context.logical_id,
            worker_id=worker_id,
            oracle_url=oracle_url,
            http_timeout=http_timeout,
            crash_on_commit=crash_on_commit,
            provider_started_file=provider_started_file,
            crash_observed_file=crash_observed_file,
            provider_start_delay=provider_start_delay,
        )

    def provider_lookup(context: Any) -> dict[str, Any]:
        query = urlencode({"logical_id": context.logical_id})
        return _request_json(
            "GET",
            f"{oracle_url.rstrip('/')}/lookup?{query}",
            timeout=http_timeout,
        )

    managed = ManagedTool(
        runtime,
        name=tool_name,
        version="1",
        scope_path=scope_path,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )

    policy = PolicyDecision(
        PolicyDecisionKind.ALLOW,
        "concurrent-crash-recovery-v1",
    )

    deadline = time.monotonic() + step_timeout
    suppressed = 0
    invocations = 0

    while time.monotonic() < deadline:
        invocations += 1

        result = managed.execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=arguments,
            policy=policy,
        )

        if result.effect.state is EffectState.COMMITTED:
            return {
                "step": step_name,
                "state": result.effect.state.value,
                "executed_by_this_worker": result.executed,
                "suppressed_attempts": suppressed,
                "invocations": invocations,
                "reason": result.reason,
            }

        if result.effect.state not in {
            EffectState.INTENDED,
            EffectState.EXECUTING,
            EffectState.UNKNOWN,
        }:
            raise RuntimeError(
                f"{step_name} entered unexpected state "
                f"{result.effect.state.value}: "
                f"{result.reason or 'no reason supplied'}"
            )

        suppressed += 1
        time.sleep(0.015)

    raise TimeoutError(f"Timed out waiting for concurrent {step_name} recovery")


def main() -> int:
    parser = argparse.ArgumentParser(description="Concurrent crash-recovery benchmark worker")
    parser.add_argument("--runtime-db-path", type=Path, required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument(
        "--role",
        choices=("winner", "recovery_winner", "competitor"),
        required=True,
    )
    parser.add_argument(
        "--crash-step",
        choices=("refund", "receipt"),
        default="refund",
    )
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--winner-release-file", type=Path, required=True)
    parser.add_argument("--competitors-release-file", type=Path, required=True)
    parser.add_argument("--recovery-winner-release-file", type=Path)
    parser.add_argument("--provider-started-file", type=Path, required=True)
    parser.add_argument("--crash-observed-file", type=Path, required=True)
    parser.add_argument("--progress-file", type=Path)
    parser.add_argument("--provider-start-delay", type=float, required=True)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--step-timeout", type=float, required=True)

    args = parser.parse_args()

    args.ready_file.parent.mkdir(parents=True, exist_ok=True)
    args.ready_file.write_text(str(os.getpid()), encoding="utf-8")

    if args.role == "winner":
        gate = args.winner_release_file
    elif args.role == "recovery_winner":
        if args.recovery_winner_release_file is None:
            raise ValueError("recovery_winner role requires --recovery-winner-release-file")
        gate = args.recovery_winner_release_file
    else:
        gate = args.competitors_release_file

    _wait_for_file(gate, args.step_timeout, f"{args.role} release gate")

    storage = SQLiteStorage(
        args.runtime_db_path,
        settle_window_seconds=0.0,
    )
    storage.initialize()

    runtime = EffectRuntime(
        storage,
        worker_id=args.worker_id,
        lease_ttl=args.lease_ttl,
    )

    try:
        refund = _run_step(
            runtime=runtime,
            endpoint="refunds",
            step_name="refund",
            tool_name="payments.refund",
            scope_path="workflow/payments",
            run_id=args.run_id,
            effect_key=f"order:{args.order_id}:refund",
            arguments={
                "order_id": args.order_id,
                "amount": args.amount,
                "currency": "USD",
            },
            worker_id=args.worker_id,
            oracle_url=args.oracle_url,
            http_timeout=args.http_timeout,
            step_timeout=args.step_timeout,
            crash_on_commit=(
                args.role in {"winner", "recovery_winner"} and args.crash_step == "refund"
            ),
            provider_started_file=args.provider_started_file,
            crash_observed_file=args.crash_observed_file,
            provider_start_delay=args.provider_start_delay,
        )

        if args.role == "winner" and args.crash_step == "refund":
            raise RuntimeError("Winner completed refund without the required crash")

        if args.progress_file is not None:
            _write_json(
                args.progress_file,
                {
                    "worker_id": args.worker_id,
                    "completed_step": "refund",
                    "refund_state": refund.get("state"),
                    "refund_executed_by_this_worker": refund.get("executed_by_this_worker"),
                },
            )

        receipt = _run_step(
            runtime=runtime,
            endpoint="emails",
            step_name="receipt",
            tool_name="notifications.send_receipt",
            scope_path="workflow/notifications",
            run_id=args.run_id,
            effect_key=f"order:{args.order_id}:receipt",
            arguments={
                "order_id": args.order_id,
                "to": "benchmark-customer@example.invalid",
                "subject": "Refund receipt",
                "body": f"Refund processed for order {args.order_id}.",
            },
            worker_id=args.worker_id,
            oracle_url=args.oracle_url,
            http_timeout=args.http_timeout,
            step_timeout=args.step_timeout,
            crash_on_commit=(
                args.role in {"winner", "recovery_winner"} and args.crash_step == "receipt"
            ),
            provider_started_file=args.provider_started_file,
            crash_observed_file=args.crash_observed_file,
            provider_start_delay=0.0,
        )

        if args.progress_file is not None:
            _write_json(
                args.progress_file,
                {
                    "worker_id": args.worker_id,
                    "completed_step": "receipt",
                    "refund_state": refund.get("state"),
                    "refund_executed_by_this_worker": refund.get("executed_by_this_worker"),
                    "receipt_state": receipt.get("state"),
                },
            )

        if args.role in {"winner", "recovery_winner"} and args.crash_step == "receipt":
            raise RuntimeError("Winner completed receipt without the required crash")

        print(
            json.dumps(
                {
                    "status": "completed",
                    "worker_id": args.worker_id,
                    "run_id": args.run_id,
                    "steps": [refund, receipt],
                },
                sort_keys=True,
            )
        )
        return 0

    finally:
        storage.close()


if __name__ == "__main__":
    raise SystemExit(main())
