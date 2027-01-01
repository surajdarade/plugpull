"""Outside-plane crash testing for agent processes."""

from plugpull.harness.controller import (
    HarnessConfig,
    HarnessError,
    HarnessReport,
    ScenarioResult,
    run_crash_comparison,
)
from plugpull.harness.matrix import (
    FaultMatrixCase,
    FaultMatrixConfig,
    FaultMatrixReport,
    FaultMatrixResult,
    FaultMatrixScore,
    build_fault_matrix_cases,
    run_fault_matrix,
)
from plugpull.harness.scorer import ScenarioScore, score_oracle_truth

__all__ = [
    "FaultMatrixCase",
    "FaultMatrixConfig",
    "FaultMatrixReport",
    "FaultMatrixResult",
    "FaultMatrixScore",
    "HarnessConfig",
    "HarnessError",
    "HarnessReport",
    "ScenarioResult",
    "ScenarioScore",
    "build_fault_matrix_cases",
    "run_crash_comparison",
    "run_fault_matrix",
    "score_oracle_truth",
]
