# Effect Oracle v1 patch notes

Adds an independent FastAPI simulator and SQLite ground-truth store under
`plugpull.sim.oracle`. The oracle is deliberately separate from `plugpull.core`,
`plugpull.runtime`, and the SUT ledger.

## New files

- `src/plugpull/sim/__init__.py`
- `src/plugpull/sim/oracle/__init__.py`
- `src/plugpull/sim/oracle/__main__.py`
- `src/plugpull/sim/oracle/app.py`
- `src/plugpull/sim/oracle/models.py`
- `src/plugpull/sim/oracle/store.py`
- `tests/oracle/conftest.py`
- `tests/oracle/test_oracle_api.py`
- `docs/EFFECT_ORACLE.md`
- `patches/pyproject-oracle-extra.patch`

## Install

Apply the pyproject patch, then run `python -m pip install -e ".[dev,oracle]"`.

## Validation performed in the build environment

- Oracle API/store tests: 35 passed.
- Python bytecode compilation: passed.
- Live Uvicorn HTTP smoke test on localhost: passed (health and refund request).
- Ruff and mypy were unavailable in the build environment; run the provided
  local quality commands before committing.

## Deliberate v1 limits

- Fault selection is per-request or a persisted default; deterministic seeded
  fault schedules are added with the harness controller.
- Lost-response and client-kill faults return explicit 599 markers for the
  controller. They are not real socket disconnects in this version.
- The Oracle supports refund, charge, and email effect endpoints, but no business
  domain policy; the scenario and scorer own expected logical effects.
- SQLite is the only oracle backend in v1.
