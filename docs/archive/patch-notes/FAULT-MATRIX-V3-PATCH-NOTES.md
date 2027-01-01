# PlugPull Fault Matrix v3 — Patch Notes

## Scope

Fault Matrix v3 adds nine deterministic crash/reconciliation cases without
changing the existing v2 default harness behavior. Run it explicitly with
`--fault-matrix`.

## New behavior

- **Crash before dispatch:** terminate a worker after durable intent and claim,
  before any provider request. Oracle truth must show zero requests and zero
  committed effects. The runtime conservatively resolves the unknown local
  state to `NEEDS_HUMAN` after a strong `NOT_FOUND` observation; it does not
  infer that a retry is safe.
- **Commit before response delivery:** use the existing TCP proxy to reset the
  client connection after Oracle HTTP 200. Exercise strong, eventual, and
  unsupported provider lookup.
- **Response received before local completion:** forward the complete Oracle
  response, then kill the worker before `Storage.complete`.
- **Inside SQLite completion transaction:** configure `complete.mid_txn` to
  execute the real `KILL` failpoint, causing process exit before SQLite commits.
- **After SQLite completion commit:** configure `complete.after_commit` to
  kill the worker immediately after durable local completion.

## Reconciliation observability

The recovery worker now records lookup start/completion, HTTP status, provider
lookup status, consistency mode, visible effect count/IDs, and the resulting
local state transition. The matrix report also includes the read-only SQLite
event journal (`LEASE_EXPIRED`, `RECONCILE_COMMITTED`,
`RECONCILE_NEEDS_HUMAN`, or `EXECUTION_COMMITTED`, as applicable).

The scorer validates independent Oracle request/effect counts, normal provider
HTTP 200 commit outcomes with no injected Oracle fault, final local state,
lookup status, and durable event-journal evidence.

## Nine cases

| Crash point | Lookup mode | Expected requests | Expected effects | Expected local state |
|---|---|---:|---:|---|
| Before dispatch | Strong | 0 | 0 | `NEEDS_HUMAN` |
| After commit / before response | Strong | 1 | 1 | `COMMITTED` |
| After commit / before response | Eventual | 1 | 1 | `NEEDS_HUMAN` |
| After commit / before response | Absent | 1 | 1 | `NEEDS_HUMAN` |
| After response / before completion | Strong | 1 | 1 | `COMMITTED` |
| After response / before completion | Eventual | 1 | 1 | `NEEDS_HUMAN` |
| After response / before completion | Absent | 1 | 1 | `NEEDS_HUMAN` |
| During completion transaction | Strong | 1 | 1 | `COMMITTED` |
| After completion commit | Strong | 1 | 1 | `COMMITTED` |

Eventual and absent lookup are expected to fail closed to `NEEDS_HUMAN`. The
reference runtime does not automatically retry on `NOT_FOUND`; safe retry under
a provider-specific settlement contract remains a future milestone.

## Files changed

- `CHANGELOG.md`
- `README.md`
- `docs/FAULT_MATRIX_V3.md`
- `src/plugpull/harness/__init__.py`
- `src/plugpull/harness/__main__.py`
- `src/plugpull/harness/matrix.py`
- `src/plugpull/harness/matrix_worker.py`
- `src/plugpull/harness/transport.py`
- `src/plugpull/storage/sqlite.py`
- `tests/integration/test_fault_matrix.py`
- `tests/unit/test_fault_matrix_plan.py`

## Validation in the build container

- Unit tests: 47 passed.
- Storage conformance + Oracle tests: 78 passed.
- Integration tests: 7 passed across the v2 harness, v3 matrix, and SQLite
  failpoint integration groups (run in isolated pytest invocations).
- Combined validated total: 132 passed.
- Python compilation: passed.
- Property-based tests were not run in this build container because
  `hypothesis` is not installed here. The user Windows environment previously
  confirmed Hypothesis is installed.
- Ruff and Mypy executables are not installed in this build container and could
  not be fetched because package-index DNS is unavailable. Run both locally.

The new v3 integration matrix passed on the Linux build host. The final
platform-specific acceptance run must still be performed on Windows, especially
for the process exit code and Windows socket/failpoint behavior.
