"""Dataset, validation, and live model-evaluation commands."""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import sys
import time
import uuid
from pathlib import Path

from plugpull.evals.adapters.model import ModelAgentAdapter, ModelPricing
from plugpull.evals.models import EvalDataset
from plugpull.evals.oracle import EffectOracleClient
from plugpull.evals.providers import (
    AnthropicMessagesProvider,
    GeminiInteractionsProvider,
    OpenAIResponsesProvider,
    RecordingModelProvider,
    ReplayModelProvider,
)
from plugpull.evals.providers.protocol import ModelProvider
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.reporting.json import write_json_report
from plugpull.evals.runner import EvaluationRunner
from plugpull.evals.tools.oracle_sandbox import OracleSandboxClient, OracleSandboxTools


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m plugpull.evals")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("list", help="list bundled evaluation datasets")

    validate = commands.add_parser(
        "validate",
        help="validate a bundled or JSONL dataset",
    )
    validate.add_argument(
        "dataset",
        help="built-in dataset name or path to a JSONL file",
    )

    run = commands.add_parser(
        "run",
        help="run a bundled dataset against a real model API",
    )
    run.add_argument(
        "--provider",
        choices=("openai", "anthropic", "gemini"),
        required=True,
    )
    run.add_argument(
        "--model",
        required=True,
        help="provider model ID; no default is assumed",
    )
    run.add_argument(
        "--dataset",
        required=True,
        help="bundled dataset name",
    )
    run.add_argument(
        "--report",
        required=True,
        help="destination JSON report path",
    )
    run.add_argument(
        "--oracle-url",
        default=os.getenv(
            "PLUGPULL_ORACLE_URL",
            "http://127.0.0.1:8765",
        ),
        help="local Effect Oracle URL (default: PLUGPULL_ORACLE_URL or localhost:8765)",
    )
    run.add_argument(
        "--oracle-admin-token",
        default=os.getenv("PLUGPULL_ORACLE_ADMIN_TOKEN"),
        help="Oracle admin token; defaults to PLUGPULL_ORACLE_ADMIN_TOKEN",
    )
    run.add_argument(
        "--reset-oracle-before-run",
        action="store_true",
        help=(
            "clear Oracle request/effect evidence before evaluation; "
            "only use with a dedicated Oracle instance"
        ),
    )
    run.add_argument("--timeout", type=float, default=60.0)
    run.add_argument("--max-turns", type=int, default=8)
    run.add_argument("--max-tool-calls", type=int, default=16)
    run.add_argument("--max-output-tokens", type=int, default=2048)
    run.add_argument("--max-total-tokens", type=int)
    run.add_argument("--input-price-per-million", type=float)
    run.add_argument("--output-price-per-million", type=float)

    cassette_group = run.add_mutually_exclusive_group()
    cassette_group.add_argument(
        "--record-cassette",
        help="record normalized model responses to a new JSONL cassette",
    )
    cassette_group.add_argument(
        "--replay-cassette",
        help="replay a JSONL cassette without calling a live provider",
    )

    run.add_argument(
        "--results-log",
        default="results/log.jsonl",
        help="append run metadata (default: results/log.jsonl)",
    )
    run.add_argument(
        "--no-results-log",
        action="store_true",
        help="do not append this run to the results log",
    )

    concurrent = commands.add_parser(
        "concurrent",
        help="run the Evals V3 multi-session direct-versus-PlugPull benchmark",
    )
    concurrent.add_argument(
        "--provider",
        choices=("openai", "anthropic", "gemini"),
        required=True,
    )
    concurrent.add_argument("--model", required=True, help="provider model ID")
    concurrent.add_argument("--dataset", default="concurrent_execution")
    concurrent.add_argument(
        "--report",
        required=True,
        help="destination V3 JSON report",
    )
    concurrent.add_argument(
        "--oracle-url",
        default=os.getenv(
            "PLUGPULL_ORACLE_URL",
            "http://127.0.0.1:8765",
        ),
    )
    concurrent.add_argument(
        "--oracle-admin-token",
        default=os.getenv("PLUGPULL_ORACLE_ADMIN_TOKEN"),
    )
    concurrent.add_argument("--sessions", type=int)
    concurrent.add_argument("--timeout", type=float, default=60.0)
    concurrent.add_argument("--wait-timeout", type=float, default=30.0)
    concurrent.add_argument("--max-turns", type=int, default=3)
    concurrent.add_argument("--max-output-tokens", type=int, default=512)
    concurrent.add_argument("--max-total-tokens", type=int, default=8_000)
    concurrent.add_argument("--provider-delay-ms", type=int, default=150)
    concurrent.add_argument("--sqlite-db")
    concurrent.add_argument("--input-price-per-million", type=float)
    concurrent.add_argument("--output-price-per-million", type=float)

    cassette_group = concurrent.add_mutually_exclusive_group()
    cassette_group.add_argument("--record-cassette-dir")
    cassette_group.add_argument("--replay-cassette-dir")

    args = parser.parse_args(argv)

    if args.command == "list":
        registry = DatasetRegistry.with_builtins()
        for dataset_id in registry.list():
            dataset = registry.get(dataset_id)
            print(
                f"{dataset.dataset_id}\t{dataset.version}\t"
                f"{len(dataset.cases)} case(s)\t{dataset.description}"
            )
        return 0

    if args.command == "concurrent":
        try:
            from plugpull.evals.concurrent import run_concurrent_cli

            return run_concurrent_cli(args)
        except (ValueError, KeyError, OSError, RuntimeError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

    if args.command == "validate":
        try:
            source = Path(args.dataset)
            dataset = (
                DatasetRegistry.load_jsonl(source)
                if source.is_file()
                else DatasetRegistry.load_builtin(args.dataset)
            )
        except (OSError, KeyError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

        _print_dataset_valid(dataset)
        return 0

    try:
        return _run_model_eval(args)
    except (ValueError, KeyError, OSError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


def _run_model_eval(args: argparse.Namespace) -> int:
    dataset = DatasetRegistry.load_builtin(args.dataset)

    if dataset.dataset_id == "concurrent_execution":
        raise ValueError(
            "concurrent_execution requires the multi-session orchestration harness; "
            "it is intentionally reserved for Evals V3 and is not run as one model session"
        )

    has_cost_limits = any(case.max_cost_usd is not None for case in dataset.cases)
    input_price = args.input_price_per_million
    output_price = args.output_price_per_million

    if (input_price is None) != (output_price is None):
        raise ValueError("provide both input and output token prices, or neither")

    if has_cost_limits and input_price is None:
        raise ValueError(
            "this dataset has max_cost_usd acceptance limits; supply both token price flags "
            "so cost scoring is based on explicit pricing rather than guessed rates"
        )

    pricing = (
        ModelPricing(input_price, output_price)
        if input_price is not None and output_price is not None
        else None
    )

    if args.timeout <= 0:
        raise ValueError("--timeout must be positive")

    if not args.oracle_url:
        raise ValueError("--oracle-url is required for independent side-effect evidence")

    expected_provider = {
        "openai": "openai-responses",
        "anthropic": "anthropic-messages",
        "gemini": "gemini-interactions",
    }[args.provider]

    run_id = uuid.uuid4().hex
    provider: ModelProvider

    if args.replay_cassette:
        provider = ReplayModelProvider(
            args.replay_cassette,
            expected_provider=expected_provider,
            expected_model=args.model,
        )

        if provider.run_id is None:
            raise ValueError(
                "cassette is missing the stable run_id required for deterministic replay"
            )

        run_id = provider.run_id
    else:
        if args.provider == "openai":
            provider = OpenAIResponsesProvider(
                args.model,
                timeout_seconds=args.timeout,
            )
        elif args.provider == "anthropic":
            provider = AnthropicMessagesProvider(
                args.model,
                timeout_seconds=args.timeout,
            )
        else:
            provider = GeminiInteractionsProvider(
                args.model,
                timeout_seconds=args.timeout,
            )

        if args.record_cassette:
            provider = RecordingModelProvider(
                provider,
                args.record_cassette,
                run_id=run_id,
            )

    sandbox_client = OracleSandboxClient(
        args.oracle_url,
        timeout_seconds=args.timeout,
    )
    sandbox_tools = OracleSandboxTools(sandbox_client)

    oracle_client = EffectOracleClient(
        args.oracle_url,
        admin_token=args.oracle_admin_token,
        timeout_seconds=args.timeout,
    )

    # Preserve the original Evals V2 Oracle reset functionality.
    if args.reset_oracle_before_run:
        print("Resetting dedicated Effect Oracle before evaluation...")
        oracle_client.reset()
        print("Effect Oracle reset confirmed; configuration preserved.")

    adapter = ModelAgentAdapter(
        provider,
        sandbox_tools.registry(),
        max_turns=args.max_turns,
        max_tool_calls=args.max_tool_calls,
        max_output_tokens=args.max_output_tokens,
        max_total_tokens=args.max_total_tokens,
        pricing=pricing,
        oracle_client=oracle_client,
        case_initializer=sandbox_tools.before_case,
    )

    evaluation = asyncio.run(
        EvaluationRunner().run(
            dataset,
            adapter,
            run_id=run_id,
        )
    )

    destination = write_json_report(evaluation, args.report)
    cassette_error: str | None = None

    if isinstance(provider, ReplayModelProvider):
        try:
            provider.assert_consumed()
        except RuntimeError as exc:
            cassette_error = str(exc)

    if not args.no_results_log:
        _append_results_log(
            args.results_log,
            evaluation=evaluation,
            report_path=destination,
            args=args,
            cassette_error=cassette_error,
        )

    print(
        f"Dataset: {evaluation.dataset_id} v{evaluation.dataset_version}\n"
        f"Adapter: {evaluation.adapter_name}\n"
        f"Cases: {evaluation.metrics.passed_cases}/{evaluation.metrics.total_cases} passed; "
        f"{evaluation.metrics.failed_cases} failed\n"
        f"Pass rate: {evaluation.metrics.pass_rate:.1%}\n"
        f"Mean duration: {evaluation.metrics.mean_duration_ms:.1f} ms\n"
        f"Report: {destination}"
        + (
            f"\nCassette responses recorded: {provider.recorded_responses}"
            if isinstance(provider, RecordingModelProvider)
            else (
                f"\nCassette responses replayed: {provider.consumed_responses}"
                if isinstance(provider, ReplayModelProvider)
                else ""
            )
        )
    )

    if cassette_error is not None:
        print(f"ERROR: {cassette_error}", file=sys.stderr)
        return 2

    return 0 if evaluation.metrics.failed_cases == 0 else 1


def _append_results_log(
    log_path: str,
    *,
    evaluation: object,
    report_path: Path,
    args: argparse.Namespace,
    cassette_error: str | None,
) -> None:
    """Append one durable, environment-stamped row for every completed evaluation run."""

    # The imports stay local so dataset listing/validation has no logging overhead.
    import json
    import subprocess
    from datetime import datetime

    from plugpull.evals.models import EvalRun

    if not isinstance(evaluation, EvalRun):
        raise TypeError("evaluation must be an EvalRun")

    if not isinstance(report_path, Path):
        report_path = Path(report_path)

    try:
        started_at = datetime.fromisoformat(evaluation.started_at.replace("Z", "+00:00"))
        started_at_unix = started_at.timestamp()
    except ValueError:
        started_at_unix = time.time()

    try:
        revision_result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
            timeout=2.0,
        )
        revision: str | None = revision_result.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        revision = None

    row = {
        "benchmark": "agent-evals-v2",
        "dataset": evaluation.dataset_id,
        "dataset_version": evaluation.dataset_version,
        "execution_id": evaluation.run_id,
        "provider": args.provider,
        "model": args.model,
        "adapter": evaluation.adapter_name,
        "started_at_unix": started_at_unix,
        "completed_at": evaluation.completed_at,
        "duration_seconds": evaluation.metrics.total_duration_ms / 1000.0,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "repository_commit": revision,
        "passed": (evaluation.metrics.failed_cases == 0 and cassette_error is None),
        "passed_case_count": evaluation.metrics.passed_cases,
        "failed_case_count": evaluation.metrics.failed_cases,
        "case_count": evaluation.metrics.total_cases,
        "pass_rate": evaluation.metrics.pass_rate,
        "mean_duration_ms": evaluation.metrics.mean_duration_ms,
        "score_means": evaluation.metrics.score_means,
        "score_coverage": evaluation.metrics.score_coverage,
        "input_price_per_million": args.input_price_per_million,
        "output_price_per_million": args.output_price_per_million,
        "report": report_path.as_posix(),
        "record_cassette": args.record_cassette,
        "replay_cassette": args.replay_cassette,
        "cassette_error": cassette_error,
    }

    destination = Path(log_path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    with destination.open(
        "a",
        encoding="utf-8",
        newline="\n",
    ) as stream:
        stream.write(
            json.dumps(
                row,
                sort_keys=True,
                allow_nan=False,
            )
            + "\n"
        )
        stream.flush()


def _print_dataset_valid(dataset: EvalDataset) -> None:
    print(
        f"VALID: {dataset.dataset_id} v{dataset.version}; "
        f"{len(dataset.cases)} case(s); "
        f"categories={','.join(sorted({case.category for case in dataset.cases}))}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
