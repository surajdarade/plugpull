# Reliability Benchmark v1 — Patch Notes

## Added

- `src/plugpull/harness/benchmark.py`
  - Repeat Fault Matrix v3 runs with recorded per-run seeds.
  - Summarize policy-correct recovery rate, unexpected/duplicate effects,
    provider request amplification, `NEEDS_HUMAN` rate, and recovery latency.
  - Measure bare provider HTTP versus durable protected normal-path latency.
  - Emit `benchmark-report.json` and preserve links to each full matrix report.
- `tests/unit/test_benchmark_statistics.py`
  - Nearest-rank percentile, empty-sample, config-validation, and seed-order tests.
- `tests/integration/test_reliability_benchmark.py`
  - Starts an independent local Oracle, runs a small benchmark, and validates
    aggregate JSON output and repeated matrix results.
- `docs/RELIABILITY_BENCHMARK_V1.md`
  - Run instructions, metric definitions, repeatability, and interpretation limits.

## Updated

- `src/plugpull/harness/matrix.py`
  - Optional execution seed controls deterministic case ordering.
  - Recovery reports include controller-observed recovery latency, including
    lease-expiry wait where required. A crash after a durable completion commit
    skips the unnecessary lease wait.
- `src/plugpull/harness/__main__.py`
  - Adds `--benchmark`, `--repetitions`, `--samples`, `--warmup-samples`, and
    `--seed` options.
- `tests/integration/test_fault_matrix.py`
  - Asserts every case carries a recovery latency measurement.
- `README.md`, `CHANGELOG.md`, `docs/FAULT_MATRIX_V3.md`
  - Document benchmark mode, metrics, and seed behavior.

## Benchmark semantics

The normal-path baseline is deliberately bare provider HTTP; the protected path
includes SQLite initialization, durable intent, claim, provider dispatch and
completion. It is an end-to-end local overhead estimate, not a feature-equivalent
comparison or a cross-machine performance claim.

Seeded runs deterministically shuffle the nine-case execution order. Logical IDs
remain unique. The seed does not currently randomize fault selection or input
payloads.

## Validation in build workspace

- Non-integration, non-property test suite: 129 passed.
- Unit tests: 51 passed.
- Crash harness integration: 1 passed (run independently).
- Fault Matrix v3 integration: 1 passed (run independently).
- Reliability Benchmark v1 integration: 1 passed (run independently).
- New benchmark unit tests and matrix-plan tests: 8 passed.
- Python compilation and benchmark CLI help: passed.
- A combined integration-suite invocation stalled after its first two tests;
  each integration test passed when run individually. This is recorded rather
  than reported as one combined green run.
- Hypothesis is not installed in this build workspace, so property tests were
  not run here. Ruff and Mypy executables are also unavailable; run all three
  checks in the project's Windows virtual environment.
