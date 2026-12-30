"""Dataset discovery and validation commands for ``python -m plugpull.evals``."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from plugpull.evals.registry import DatasetRegistry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m plugpull.evals")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="list bundled evaluation datasets")
    validate = commands.add_parser("validate", help="validate a bundled or JSONL dataset")
    validate.add_argument("dataset", help="built-in dataset name or path to a JSONL file")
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
    print(
        f"VALID: {dataset.dataset_id} v{dataset.version}; "
        f"{len(dataset.cases)} case(s); "
        f"categories={','.join(sorted({case.category for case in dataset.cases}))}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
