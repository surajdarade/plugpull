# PlugPull

**Pull the plug on your AI agent mid-action and prove it still does the right thing.**

PlugPull crash-tests agent setups from the outside against an independent ground truth, and ships a small reference runtime that makes agent actions safe to retry, resume and audit.

## Project status

Early implementation. The first milestone establishes the effect state machine, storage contract, and SQLite schema. No benchmark results or correctness claims are published until they are produced by reproducible runs and recorded in `results/log.jsonl`.

## Scope and guarantees

PlugPull does not claim exactly-once delivery. Its target is effectively-once effects under explicitly stated provider and storage assumptions, while surfacing ambiguous outcomes as `UNKNOWN` rather than guessing.

The harness and its independent effect oracle are the primary product. The reference runtime is one system under test as well as a reusable library.

## Development

Requires Python 3.11+.

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\mypy.exe
.\.venv\Scripts\lint-imports.exe
```

## Engineering rules

- Interfaces first, tests second, implementation third.
- Core and runtime remain independent of agent frameworks and integrations.
- Unit tests do not access the network; the effect oracle runs locally.
- Every discovered failure becomes a regression test and a finding.
- Benchmark numbers are generated from recorded runs; never invent or hand-edit them.

## License

MIT. See `LICENSE`.
