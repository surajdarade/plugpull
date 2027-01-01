"""Deterministic comparison of two runs over the same dataset version."""

from __future__ import annotations

from dataclasses import dataclass

from plugpull.evals.models import EvalRun


@dataclass(frozen=True, slots=True)
class RunComparison:
    baseline_run_id: str
    candidate_run_id: str
    dataset_id: str
    matched_case_count: int
    baseline_pass_rate: float
    candidate_pass_rate: float
    pass_rate_delta: float
    improved_case_ids: tuple[str, ...]
    regressed_case_ids: tuple[str, ...]
    unchanged_case_ids: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "baseline_run_id": self.baseline_run_id,
            "candidate_run_id": self.candidate_run_id,
            "dataset_id": self.dataset_id,
            "matched_case_count": self.matched_case_count,
            "baseline_pass_rate": self.baseline_pass_rate,
            "candidate_pass_rate": self.candidate_pass_rate,
            "pass_rate_delta": self.pass_rate_delta,
            "improved_case_ids": list(self.improved_case_ids),
            "regressed_case_ids": list(self.regressed_case_ids),
            "unchanged_case_ids": list(self.unchanged_case_ids),
        }


def compare_runs(baseline: EvalRun, candidate: EvalRun) -> RunComparison:
    """Compare pass/fail outcomes for cases present in both runs.

    Runs must use the same dataset ID and version. Adapter names may differ,
    which supports model/provider comparisons on an identical dataset.
    """

    if baseline.dataset_id != candidate.dataset_id:
        raise ValueError("runs must use the same dataset_id")
    if baseline.dataset_version != candidate.dataset_version:
        raise ValueError("runs must use the same dataset_version")
    baseline_cases = {result.case.case_id: result for result in baseline.results}
    candidate_cases = {result.case.case_id: result for result in candidate.results}
    shared = sorted(set(baseline_cases) & set(candidate_cases))
    if not shared:
        raise ValueError("runs do not contain any matching case IDs")
    improved = tuple(
        case_id
        for case_id in shared
        if candidate_cases[case_id].passed and not baseline_cases[case_id].passed
    )
    regressed = tuple(
        case_id
        for case_id in shared
        if baseline_cases[case_id].passed and not candidate_cases[case_id].passed
    )
    unchanged = tuple(
        case_id
        for case_id in shared
        if baseline_cases[case_id].passed == candidate_cases[case_id].passed
    )
    baseline_rate = sum(baseline_cases[key].passed for key in shared) / len(shared)
    candidate_rate = sum(candidate_cases[key].passed for key in shared) / len(shared)
    return RunComparison(
        baseline_run_id=baseline.run_id,
        candidate_run_id=candidate.run_id,
        dataset_id=baseline.dataset_id,
        matched_case_count=len(shared),
        baseline_pass_rate=baseline_rate,
        candidate_pass_rate=candidate_rate,
        pass_rate_delta=candidate_rate - baseline_rate,
        improved_case_ids=improved,
        regressed_case_ids=regressed,
        unchanged_case_ids=unchanged,
    )
