# Failpoint storage-hook integration patch

This is an additive integration patch on top of SQLite Storage Conformance
v1 and Failpoint Engine v1.

## Files

- Replaces `src/plugpull/storage/sqlite.py` with the same storage
  implementation plus operation-specific transaction failpoint boundaries.
- Corrects the failpoint runtime `Mapping` import to `collections.abc`.
- Adds `tests/integration/test_sqlite_failpoint_hooks.py`.
- Adds `docs/FAILPOINT_INTEGRATION.md`.

## Important crash semantics

`mid_txn` runs inside the rollback guard. A raised failpoint rolls back.
`after_commit` runs only after SQLite commits. A raised failpoint leaves the
durable state committed, modelling a crash/lost acknowledgement.

No executor/provider hooks are claimed in this patch; they are added when
the executor and effect-oracle path are implemented.
