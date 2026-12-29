# Pre-registered experiment definitions live here.

- `unified-reliability-fault-matrix-v1.toml` pre-registers the aggregate run
  across crash-point/lookup, concurrent-dispatch, refund-crash, and
  receipt-crash suites. Commit it before running the unified CLI mode.

- `multi-crash-schedule-exploration-v1.toml` pre-registers a seeded schedule
  explorer for one workflow with two sequential post-provider-commit process
  crashes, parameter shrinking, and exact schedule replay. Commit it before
  running the exploration CLI.
