"""Dataset, validation, and live model-evaluation commands."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

from plugpull.evals.adapters.model import ModelAgentAdapter, ModelPricing
from plugpull.evals.models import EvalDataset
from plugpull.evals.oracle import EffectOracleClient
from plugpull.evals.providers import (
    AnthropicMessagesProvider,
    GeminiInteractionsProvider,
    OpenAIResponsesProvider,
)
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.reporting.json import write_json_report
from plugpull.evals.runner import EvaluationRunner
from plugpull.evals.tools.oracle_sandbox import OracleSandboxClient, OracleSandboxTools


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m plugpull.evals")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="list bundled evaluation datasets")
    validate = commands.add_parser("validate", help="validate a bundled or JSONL dataset")
    validate.add_argument("dataset", help="built-in dataset name or path to a JSONL file")
    run = commands.add_parser("run", help="run a bundled dataset against a real model API")
    run.add_argument("--provider", choices=("openai", "anthropic", "gemini"), required=True)
    run.add_argument("--model", required=True, help="provider model ID; no default is assumed")
    run.add_argument("--dataset", required=True, help="bundled dataset name")
    run.add_argument("--report", required=True, help="destination JSON report path")
    run.add_argument(
        "--oracle-url",
        default=os.getenv("PLUGPULL_ORACLE_URL", "http://127.0.0.1:8765"),
        help="local Effect Oracle URL (default: PLUGPULL_ORACLE_URL or localhost:8765)",
    )
    run.add_argument(
        "--oracle-admin-token",
        default=os.getenv("PLUGPULL_ORACLE_ADMIN_TOKEN"),
        help="Oracle admin token; defaults to PLUGPULL_ORACLE_ADMIN_TOKEN",
    )
    run.add_argument("--timeout", type=float, default=60.0)
    run.add_argument("--max-turns", type=int, default=8)
    run.add_argument("--max-tool-calls", type=int, default=16)
    run.add_argument("--max-output-tokens", type=int, default=2048)
    run.add_argument("--max-total-tokens", type=int)
    run.add_argument("--input-price-per-million", type=float)
    run.add_argument("--output-price-per-million", type=float)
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

    if args.provider == "openai":
        provider = OpenAIResponsesProvider(args.model, timeout_seconds=args.timeout)
    elif args.provider == "anthropic":
        provider = AnthropicMessagesProvider(args.model, timeout_seconds=args.timeout)
    else:
        provider = GeminiInteractionsProvider(args.model, timeout_seconds=args.timeout)

    sandbox_client = OracleSandboxClient(args.oracle_url, timeout_seconds=args.timeout)
    sandbox_tools = OracleSandboxTools(sandbox_client)
    oracle_client = EffectOracleClient(
        args.oracle_url,
        admin_token=args.oracle_admin_token,
        timeout_seconds=args.timeout,
    )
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
    evaluation = asyncio.run(EvaluationRunner().run(dataset, adapter))
    destination = write_json_report(evaluation, args.report)
    print(
        f"Dataset: {evaluation.dataset_id} v{evaluation.dataset_version}\n"
        f"Adapter: {evaluation.adapter_name}\n"
        f"Cases: {evaluation.metrics.passed_cases}/{evaluation.metrics.total_cases} passed; "
        f"{evaluation.metrics.failed_cases} failed\n"
        f"Pass rate: {evaluation.metrics.pass_rate:.1%}\n"
        f"Mean duration: {evaluation.metrics.mean_duration_ms:.1f} ms\n"
        f"Report: {destination}"
    )
    return 0 if evaluation.metrics.failed_cases == 0 else 1


def _print_dataset_valid(dataset: EvalDataset) -> None:
    print(
        f"VALID: {dataset.dataset_id} v{dataset.version}; "
        f"{len(dataset.cases)} case(s); "
        f"categories={','.join(sorted({case.category for case in dataset.cases}))}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
