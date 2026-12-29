# Pre-registered experiment definitions live here.

- `unified-reliability-fault-matrix-v1.toml` pre-registers the aggregate run
  across crash-point/lookup, concurrent-dispatch, refund-crash, and
  receipt-crash suites. Commit it before running the unified CLI mode.

- `multi-crash-schedule-exploration-v1.toml` pre-registers a seeded schedule
  explorer for one workflow with two sequential post-provider-commit process
  crashes, parameter shrinking, and exact schedule replay. Commit it before
  running the exploration CLI.

- `postgres-storage-parity-v1.toml` pre-registers the PostgreSQL backend
  conformance suite and concurrent budget-reservation test. Run against the
  pinned local PostgreSQL Compose service; do not merge PostgreSQL benchmark
  figures with native SQLite results.
