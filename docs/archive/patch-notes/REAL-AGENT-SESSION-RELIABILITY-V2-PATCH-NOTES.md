# Real-Agent Session Reliability Benchmark v2 — Patch Notes

## Purpose

This overlay adds a second real-agent reliability benchmark. V1 proves recovery
of an individual managed tool call after the provider commits and the worker
fails. V2 extends that boundary to persistent framework/application state and a
multi-step workflow:

`plan -> refund -> receipt`

The worker crashes after the Oracle commits the refund but before PlugPull
persists local completion. The parent expires the lease, reconciles from
independent Oracle truth, and starts a fresh process to restore framework state.
The resumed workflow re-enters the same business effect under a new transient
call identity, must suppress a second refund dispatch, and then complete the
receipt step.

## Framework-specific recovery

- **LangGraph:** uses a file-backed `SqliteSaver` checkpoint. The recovery
  process reopens the same `thread_id`, verifies that the interrupted `refund`
  node is pending, and resumes the graph from that checkpoint.
- **OpenAI Agents SDK:** uses a file-backed `SQLiteSession`. The recovery
  process reopens the same session and runs a new scripted turn with a newly
  generated tool-call ID. SDK session history is restored, while PlugPull's
  effect ledger and Oracle determine whether the refund may execute again.
- **MCP:** stdio protocol sessions are not resumed. The recovery worker starts
  a fresh MCP server process and client connection, reloads a trusted
  application-owned recovery envelope, and verifies that the server PID
  changed. MCP request IDs are not used as business-effect identity.

The receipt step is a deterministic continuation marker, not a second external
provider side effect. No live LLM API calls are made.

## Files in this overlay

- `CHANGELOG.md`
- `README.md`
- `pyproject.toml`
- `docs/REAL_AGENT_SESSION_RELIABILITY_V2.md`
- `src/plugpull/harness/__main__.py`
- `src/plugpull/harness/agent_session_mcp_server.py`
- `src/plugpull/harness/agent_session_reliability.py`
- `src/plugpull/harness/agent_session_worker.py`
- `tests/unit/test_harness_cli.py`
- `tests/unit/test_agent_session_reliability_benchmark.py`
- `tests/integration/test_real_agent_session_reliability_benchmark.py`

## Dependencies

The `agent-benchmark` optional extra now includes
`langgraph-checkpoint-sqlite>=3.0.0`. Reinstall the extra after applying the
overlay:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[agent-benchmark]"
```

## Run

Start the Effect Oracle separately. Then run from the repository root:

```powershell
$RunDir = ".\plugpull-runs\real-agent-v2-20261228"
New-Item -ItemType Directory -Force $RunDir | Out-Null
.\.venv\Scripts\python.exe -m plugpull.harness `
    --agent-session-reliability-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --seed 20261229
$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

The report is written to
`agent-session-reliability-report.json` under the selected work directory.

## Validation performed while preparing this overlay

- `python -m compileall -q src tests` — passed.
- `python -m pytest -q tests/unit` — 197 passed.
- `python -m pytest -q -m 'not integration' --ignore=tests/property` —
  280 passed, 3 skipped, 9 deselected.
- The three framework-specific optional integration suites were not executed
  in the overlay build environment because LangGraph, OpenAI Agents SDK, and
  MCP packages are not installed there. Ruff, Mypy, and Hypothesis are also
  unavailable in that environment. Run the full project gates in the target
  Windows virtual environment after installing the `agent-benchmark` extra.

## Important interpretation limits

- The test uses a deterministic local Effect Oracle and scripted model outputs;
  it is not a live LLM or production payment-provider test.
- LangGraph recovery uses the SQLite checkpointer and a pending graph node; it
  does not validate every possible checkpointer backend or durability mode.
- OpenAI Agents recovery validates SQLite session restoration followed by a
  new scripted run. It does not cover every serialized `RunState`, approval,
  or interrupted-run variant.
- MCP recovery creates a new stdio protocol session and relies on a trusted
  application recovery envelope; it does not restore the old MCP session.
- The Oracle confirms one provider effect under its simulator idempotency and
  strong-lookup contract. This is not a universal exactly-once guarantee.
