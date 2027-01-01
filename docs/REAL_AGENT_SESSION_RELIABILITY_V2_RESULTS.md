# PlugPull — Real-Agent Session Reliability V2 Results

| Run metadata | Value |
|---|---|
| Run date | 2027-01-01 |
| Execution ID | `71302fe1fa1141ff86570f56c0e88bda` |
| Seed | `20261229` |
| Platform | Windows-11-10.0.26300-SP0 |
| Python | 3.14.3 |
| Oracle | `http://127.0.0.1:8765` |
| Overall result | **PASS** |
| Duration | 14.944 seconds |
| Frameworks | langgraph, openai-agents, mcp |

## Executive summary

The V2 checkpoint/session recovery benchmark passed for all three tested integrations: LangGraph, OpenAI Agents SDK, and MCP. Each scenario observed the post-provider-commit crash boundary, reconciled the single committed refund against independent Effect Oracle truth, restored the relevant framework/application state, suppressed a replayed refund, and completed the receipt continuation step.

The final Oracle state was one provider request and one effect instance per framework (three requests and three effects across the complete run). This demonstrates recovery under the benchmark's local simulator contracts; it is not a universal exactly-once guarantee or a live-provider/live-LLM test.

## Results

| Framework | Result | Recovery total | Reconcile | Provider requests | Effects | Final state | State restored | Replay suppressed | Receipt completed |
|---|---:|---:|---:|---:|---:|---|---|---|---|
| langgraph | PASS | 685.135 ms | 34.825 ms | 1 | 1 | COMMITTED | Yes | Yes | Yes |
| openai-agents | PASS | 681.242 ms | 30.900 ms | 1 | 1 | COMMITTED | Yes | Yes | Yes |
| mcp | PASS | 678.378 ms | 28.105 ms | 1 | 1 | COMMITTED | Yes | Yes | Yes |

## Framework-specific observations

### LangGraph
- The file-backed SQLite checkpoint was restored under the same thread ID.
- The `refund` node was pending before resume and re-executed.
- PlugPull returned `already_committed`; the receipt step then completed.
- Reconciliation: **34.825 ms**; recovery total: **685.135 ms**.

### OpenAI Agents SDK
- The file-backed `SQLiteSession` was restored.
- Session history increased from 2 items before resume to 8 after resume.
- A regenerated tool-call identity was used; the refund was not dispatched again.
- The agent completed with: `Refund verified and receipt sent.`
- Reconciliation: **30.900 ms**; recovery total: **681.242 ms**.

### MCP
- The crash worker observed `ConnectionClosedError` / `transport_interrupted`.
- MCP server PID changed from **3900** to **38088**.
- The client reconnected using a new stdio session and verified the recovery envelope.
- PlugPull rejected a fresh refund execution because the existing effect was already `COMMITTED`; the receipt step completed.
- Reconciliation: **28.105 ms**; recovery total: **678.378 ms**.

## Correctness interpretation

- **Crash boundary:** observed for all three framework scenarios.
- **Independent ground truth:** Oracle lookup returned `FOUND`; reconciliation resolved each effect to `COMMITTED`.
- **Duplicate suppression:** one provider request and one effect instance per framework.
- **Workflow continuation:** the receipt step completed after recovery.
- **Identity drift:** application/transport identity changed while the trusted business-effect identity remained stable.
- **Oracle configuration:** prior configuration was restored after the benchmark.

## Scope and limitations

- Deterministic scripted workflows and a local Effect Oracle were used; no live LLM API calls or production payment providers were involved.
- LangGraph recovery covers the SQLite checkpointer path and pending-node resume, not every checkpointer backend or durability mode.
- OpenAI Agents SDK coverage restores `SQLiteSession` and starts a new scripted run; it is not exhaustive coverage of all `RunState`, approval, or interrupted-run variants.
- MCP stdio protocol sessions are not resumed. A new server process and client session are created, and trusted application identity is reloaded from the host-owned recovery envelope.
- The receipt is a deterministic continuation marker, not a second provider-side effect.
- Results cover one local Windows machine and the configured simulator idempotency/strong-lookup contract. They do not establish universal exactly-once semantics, cross-host fencing, power-loss durability, or production-provider behavior.

## Reproduction

```powershell
$RunLabel = "windows-20270101"
$RunDir = ".\plugpull-runs\real-agent-v2-$RunLabel"
New-Item -ItemType Directory -Force $RunDir | Out-Null

& .\.venv\Scripts\python.exe -m plugpull.harness `
    --agent-session-reliability-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --seed 20261229 2>&1 | Tee-Object -FilePath "$RunDir\console-output.txt"

$ExitCode = $LASTEXITCODE
Write-Host "Benchmark exit code: $ExitCode"
```

**Machine-readable evidence:** [`artifacts/evidence/real-agent-session-reliability-v2-windows-20270101.json`](../artifacts/evidence/real-agent-session-reliability-v2-windows-20270101.json).
