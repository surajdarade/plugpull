# PlugPull failpoint engine – implementation notes

This patch adds the opt-in failpoint runtime and AST catalogue scanner without
modifying the existing SQLite backend, package configuration, or existing files.

Files added:
- `src/plugpull/failpoints/runtime.py`
- `src/plugpull/failpoints/catalog.py`
- `src/plugpull/failpoints/__init__.py`
- `tests/unit/test_failpoints.py`
- `tests/unit/test_failpoint_catalog.py`
- `docs/FAILPOINTS.md`

The crash-plan top-level shape is `{"failpoints": [...]}`. Hit counters are
per concrete point and process; they are reset on a process-ID change. The plan
is loaded from `PLUGPULL_FAILPOINTS` once when the runtime module is imported.
`FREEZE` is deliberately unsupported on Windows. The patch does not yet wire
hooks into executor/storage/oracle call sites; hook placement is a separate
reviewed change once those call sites are available in the integrated repository.

Validation performed in the patch environment:
- 25 failpoint/catalogue tests passed.
- 76 combined runnable tests passed from the Day 1 + SQLite conformance + failpoint
  source snapshots, excluding the two pre-existing Hypothesis property tests
  because Hypothesis is not installed in that environment.
- Python compile checks passed.
- Ruff and mypy executables were unavailable in that environment; run them locally.

Run in the repository:

```powershell
.\.venv\Scripts\python.exe -m ruff format .
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m mypy
.\.venv\Scripts\python.exe -m mypy --strict src/plugpull/failpoints
.\.venv\Scripts\lint-imports.exe
```
