"""Independent PostgreSQL-backed PlugPull runtime process for V9.

Every invocation creates its own PostgresStorage and EffectRuntime objects.
Processes coordinate only through the shared PostgreSQL schema and filesystem
start barrier; no Python locks or in-process runtime state are shared.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.types import ExecutionOutcome, OutcomeKind
from plugpull.runtime import EffectRuntime
from plugpull.storage.postgres import PostgresStorage

CRASH_EXIT_CODE = 86


def _json_request(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    body = None
    request_headers = dict(headers or {})
    if payload is not None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=request_headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except (URLError, OSError) as exc:
        raise RuntimeError(f"Oracle {method} failed: {type(exc).__name__}") from exc
    with response:
        raw = response.read()
        status = int(response.status)
    try:
        decoded = json.loads(raw) if raw else {}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RuntimeError("Oracle returned invalid JSON") from exc
    if not isinstance(decoded, dict):
        raise RuntimeError("Oracle returned a non-object response")
    return status, decoded


def _provider_commit(args: argparse.Namespace) -> dict[str, Any]:
    status, response = _json_request(
        "POST",
        f"{args.oracle_url.rstrip('/')}/refunds",
        payload={
            "logical_id": args.logical_id,
            "order_id": args.order_id,
            "amount": args.amount,
            "currency": "USD",
            "reason": "PlugPull PostgreSQL multi-instance V9 benchmark",
        },
        headers={
            "Idempotency-Key": args.idempotency_key,
            "X-PP-Runtime-Instance": args.worker_id,
            "X-PP-Seed": str(args.seed),
        },
        timeout=args.http_timeout,
    )
    if status != 200 or response.get("status") != "committed":
        raise RuntimeError(f"Oracle refund was not committed: HTTP {status}")
    result = response.get("result")
    if not isinstance(result, dict) or not isinstance(result.get("provider_effect_id"), str):
        raise RuntimeError("Oracle response omitted provider_effect_id")
    return response


def _lookup(args: argparse.Namespace) -> dict[str, Any]:
    query = urlencode({"logical_id": args.logical_id})
    status, response = _json_request(
        "GET",
        f"{args.oracle_url.rstrip('/')}/lookup?{query}",
        timeout=args.http_timeout,
    )
    if status != 200:
        raise RuntimeError(f"Oracle lookup failed: HTTP {status}")
    return response


def _wait_for_release(gate_file: Path, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if gate_file.is_file():
            return
        time.sleep(0.01)
    raise TimeoutError("start barrier was not released before timeout")


def _write_result(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def _run(args: argparse.Namespace) -> int:
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    if not dsn:
        raise RuntimeError("PLUGPULL_TEST_POSTGRES_DSN is required")

    storage = PostgresStorage(
        dsn,
        schema=args.schema,
        settle_window_seconds=0.0,
        connect_timeout_seconds=5,
    )
    runtime = EffectRuntime(
        storage,
        worker_id=args.worker_id,
        lease_ttl=args.lease_ttl,
    )
    try:
        # Establish this process's own database connection before joining the
        # barrier. The parent initialized the schema; workers never share clients.
        with storage.connection():
            pass
        args.ready_file.parent.mkdir(parents=True, exist_ok=True)
        args.ready_file.write_text(str(os.getpid()), encoding="utf-8")
        _wait_for_release(args.gate_file, args.barrier_timeout)

        started = time.perf_counter()
        if args.action == "claim":
            claim = runtime.claim(args.effect_id)
            if hasattr(claim, "reason"):
                result = {
                    "status": "denied",
                    "reason": claim.reason,
                    "worker_id": args.worker_id,
                    "pid": os.getpid(),
                }
            else:
                provider = _provider_commit(args)
                provider_result = provider["result"]
                completed = runtime.complete(
                    args.effect_id,
                    claim.fence,
                    ExecutionOutcome(
                        OutcomeKind.COMMITTED,
                        result=provider_result,
                        provider_ref=provider_result["provider_effect_id"],
                    ),
                )
                if hasattr(completed, "reason"):
                    raise RuntimeError(f"winner completion rejected: {completed.reason}")
                result = {
                    "status": "committed",
                    "fence": claim.fence,
                    "attempt_no": claim.attempt_no,
                    "provider_effect_id": provider_result["provider_effect_id"],
                    "worker_id": args.worker_id,
                    "pid": os.getpid(),
                }
        elif args.action == "crash_after_provider":
            claim = runtime.claim(args.effect_id)
            if hasattr(claim, "reason"):
                raise RuntimeError(f"crash owner could not claim effect: {claim.reason}")
            _provider_commit(args)
            os.write(
                2,
                (
                    "PLUGPULL_V9: provider committed; terminating runtime instance "
                    f"{args.worker_id} before local completion\n"
                ).encode("utf-8"),
            )
            # Intentional hard termination: the provider committed, but this
            # runtime instance must not persist the local completion.
            os._exit(CRASH_EXIT_CODE)
        elif args.action == "recover":
            expired = runtime.expire_stale_executions(limit=100)
            observation = _lookup(args)
            recovered = runtime.reconcile_lookup(
                args.effect_id,
                observation,
                expected_logical_id=args.logical_id,
                reconcile_ttl=args.reconcile_ttl,
            )
            if hasattr(recovered, "reason"):
                result = {
                    "status": "denied",
                    "reason": recovered.reason,
                    "expired_leases": expired,
                    "worker_id": args.worker_id,
                    "pid": os.getpid(),
                }
            else:
                result = {
                    "status": "reconciled",
                    "state": recovered.state.value,
                    "fence": recovered.fence,
                    "expired_leases": expired,
                    "worker_id": args.worker_id,
                    "pid": os.getpid(),
                }
        elif args.action == "stale_complete":
            stale = runtime.complete(
                args.effect_id,
                args.stale_fence,
                ExecutionOutcome(
                    OutcomeKind.COMMITTED,
                    result={"stale": True},
                    provider_ref="stale-provider-reference",
                ),
            )
            result = {
                "status": "rejected" if hasattr(stale, "reason") else "unexpectedly_completed",
                "reason": stale.reason if hasattr(stale, "reason") else None,
                "worker_id": args.worker_id,
                "pid": os.getpid(),
            }
        else:
            raise ValueError(f"unsupported worker action: {args.action}")

        result["elapsed_ms"] = round((time.perf_counter() - started) * 1_000, 3)
        _write_result(args.result_file, result)
        return 0
    except BaseException as exc:
        _write_result(
            args.result_file,
            {
                "status": "error",
                "error": f"{type(exc).__name__}: {exc}",
                "worker_id": args.worker_id,
                "pid": os.getpid(),
            },
        )
        return 1
    finally:
        storage.close()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--action",
        choices=("claim", "crash_after_provider", "recover", "stale_complete"),
        required=True,
    )
    parser.add_argument("--schema", required=True)
    parser.add_argument("--effect-id", required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--logical-id", required=True)
    parser.add_argument("--idempotency-key", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--gate-file", type=Path, required=True)
    parser.add_argument("--result-file", type=Path, required=True)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, default=0.8)
    parser.add_argument("--reconcile-ttl", type=float, default=5.0)
    parser.add_argument("--barrier-timeout", type=float, default=30.0)
    parser.add_argument("--http-timeout", type=float, default=10.0)
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--stale-fence", type=int, default=1)
    return parser


def main() -> int:
    args = _parser().parse_args()
    try:
        return _run(args)
    except BaseException as exc:
        print(f"V9 worker failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
