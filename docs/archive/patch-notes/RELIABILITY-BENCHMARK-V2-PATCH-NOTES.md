# Reliability Benchmark v2 patch notes

## Added

- `src/plugpull/harness/scaling.py`: cold SQLite initialization samples and
  synchronized direct/protected concurrency workloads.
- `tests/unit/test_scalability_benchmark.py`: input validation, parsing, and
  independent Oracle-result scoring unit tests.
- `tests/integration/test_scalability_benchmark.py`: local Oracle integration
  test using multiple concurrency levels and one shared SQLite database for
  the protected path.
- `docs/RELIABILITY_BENCHMARK_V2.md`: methodology, invocation, and interpretation.

## Updated

- `src/plugpull/harness/__main__.py`: adds `--scale-benchmark`,
  `--concurrency-levels`, `--operations-per-worker`,
  `--warmup-operations-per-worker`, `--startup-samples`, and
  `--sqlite-busy-timeout-ms`, and `--http-timeout`.

## Measurement semantics

- SQLite schema initialization is measured separately from the steady-state
  operation workload.
- Throughput speedup and parallel efficiency are reported against the lowest
  configured concurrency level. SQLite phase latencies and busy/locked errors
  are surfaced as contention indicators.
- Direct and protected workloads run at the same concurrency level with a
  synchronized worker start.
- All protected workers at one concurrency level share one file-backed SQLite
  database to make lock contention observable.
- Oracle is reset between warmup and measured workloads and between modes.
- A mode passes only if every operation succeeds and independent Oracle truth
  shows exactly one request and one committed effect per expected logical ID.
- Direct HTTP and protected runtime are intentionally not described as
  feature-equivalent alternatives.

## Known limits

- Results are local-host measurements; they do not substitute for a distributed
  multi-host or production-provider benchmark.
- p95/p99 values are descriptive at small sample sizes.
- A concurrency level of 500 is configurable but should only be used when the
  host and Oracle server have adequate capacity.

## Validation performed in the build workspace

- `compileall` for the new harness module and new tests: passed.
- CLI help/import smoke test: passed.
- Unit + conformance + Oracle suites: 138 passed.
- New scalability integration test (concurrency 1, 3, and 10): 1 passed.
- Existing crash-harness integration test: 1 passed when run individually.
- Existing fault-matrix integration test: 1 passed when run individually.
- Existing v1 reliability benchmark integration test: 1 passed when run individually.
- Existing SQLite failpoint integration tests: 5 passed when run individually.
- A sequential invocation of multiple process-based integration files timed out
  intermittently in this build container; the affected integration files passed
  individually.
- Hypothesis, Ruff, and Mypy are not installed in the build container. The
  property-based suite and those static checks must be run in the user's venv.
