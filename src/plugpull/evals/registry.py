"""Built-in and user-defined JSONL evaluation dataset registry."""

from __future__ import annotations

import json
from importlib.resources import files
from pathlib import Path
from typing import Any

from plugpull.evals.models import EvalCase, EvalDataset

_BUILTIN_DESCRIPTIONS = {
    "tool_selection": "Select the appropriate tool for a user task.",
    "argument_extraction": "Extract exact structured arguments from a natural-language request.",
    "multi_step_workflows": "Plan and execute an ordered sequence of dependent tool calls.",
    "failure_recovery": "Recover a workflow after an ambiguous provider acknowledgement.",
    "concurrent_execution": (
        "Preserve one business effect when concurrent agent sessions replay a task."
    ),
}


class DatasetRegistry:
    """Registry for versioned evaluation datasets stored as JSON Lines."""

    def __init__(self) -> None:
        self._datasets: dict[str, EvalDataset] = {}

    @classmethod
    def with_builtins(cls) -> DatasetRegistry:
        registry = cls()
        for dataset_id in sorted(_BUILTIN_DESCRIPTIONS):
            registry.register(registry.load_builtin(dataset_id))
        return registry

    @staticmethod
    def list_builtins() -> tuple[str, ...]:
        return tuple(sorted(_BUILTIN_DESCRIPTIONS))

    @staticmethod
    def load_builtin(dataset_id: str) -> EvalDataset:
        if dataset_id not in _BUILTIN_DESCRIPTIONS:
            raise KeyError(f"unknown built-in dataset {dataset_id!r}")
        resource = files("plugpull.evals.datasets").joinpath(f"{dataset_id}.jsonl")
        content = resource.read_text(encoding="utf-8")
        cases = _parse_jsonl(content, source=f"built-in dataset {dataset_id}")
        return EvalDataset(
            dataset_id=dataset_id,
            version="1.0",
            description=_BUILTIN_DESCRIPTIONS[dataset_id],
            cases=cases,
        )

    @staticmethod
    def load_jsonl(
        path: str | Path,
        *,
        dataset_id: str | None = None,
        version: str = "1.0",
        description: str = "",
    ) -> EvalDataset:
        source = Path(path)
        content = source.read_text(encoding="utf-8")
        cases = _parse_jsonl(content, source=str(source))
        return EvalDataset(
            dataset_id=dataset_id or source.stem,
            version=version,
            description=description,
            cases=cases,
        )

    def register(self, dataset: EvalDataset, *, replace: bool = False) -> None:
        if not isinstance(dataset, EvalDataset):
            raise TypeError("dataset must be an EvalDataset")
        if dataset.dataset_id in self._datasets and not replace:
            raise ValueError(f"dataset {dataset.dataset_id!r} is already registered")
        self._datasets[dataset.dataset_id] = dataset

    def get(self, dataset_id: str) -> EvalDataset:
        try:
            return self._datasets[dataset_id]
        except KeyError as exc:
            raise KeyError(f"dataset {dataset_id!r} is not registered") from exc

    def list(self) -> tuple[str, ...]:
        return tuple(sorted(self._datasets))


def _parse_jsonl(content: str, *, source: str) -> tuple[EvalCase, ...]:
    cases: list[EvalCase] = []
    for line_number, raw_line in enumerate(content.splitlines(), start=1):
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        try:
            value: Any = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{source}:{line_number}: invalid JSON: {exc.msg}") from exc
        if not isinstance(value, dict):
            raise ValueError(f"{source}:{line_number}: each JSONL line must be an object")
        try:
            cases.append(EvalCase.from_dict(value))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{source}:{line_number}: invalid evaluation case: {exc}") from exc
    if not cases:
        raise ValueError(f"{source}: dataset contains no evaluation cases")
    return tuple(cases)
