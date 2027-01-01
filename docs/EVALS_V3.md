# PlugPull Evals V3 — Concurrent Agent Execution

## Objective

Evals V3 compares six independent model-backed agent sessions performing the same
support-ticket creation task under two conditions:

1. **Direct control:** every session calls the independent Effect Oracle directly,
   without a PlugPull runtime ledger or an idempotency key.
2. **PlugPull protected:** every session calls the same tool through `ManagedTool`;
   all sessions share one durable SQLite ledger and one stable effect identity.

The Effect Oracle is the independent source of provider-side request/effect truth.
The protected ledger is stored separately from the Oracle database.

## Benchmark case

`concurrent_execution.jsonl` specifies six sessions creating ticket `TKT-5001`
for customer `C-100`. Each session must select `create_support_ticket`, supply the
exact identifiers, and return the ticket reference.

Expected control result for six sessions:

- 6 provider requests
- 6 committed effects
- 5 duplicate effects

Expected PlugPull-protected result:

- 1 provider request
- 1 committed effect
- 0 duplicate effects
- 1 PlugPull dispatching session; the other five observe the committed shared effect

The overall experiment passes only when all six model sessions succeed in both
conditions and both Oracle observations match their expected counts.

## Running a live recording

Start the dedicated Effect Oracle in a separate PowerShell terminal:

```powershell
cd C:\Users\SurajNarayanDarade\Documents\plugpull
.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

If the Oracle was started with `PLUGPULL_ORACLE_ADMIN_TOKEN`, set that same
variable in both terminals; the runner forwards it for independent truth reads.

In the project terminal, with the provider key already configured in the environment:

```powershell
.\scripts\run_evals_v3_concurrency.ps1 `
    -Provider anthropic `
    -Model "claude-haiku-5-5"
```

A live run makes model API calls for each session in both conditions. With six
sessions and the expected two-turn tool loop, budget for up to 24 model requests.
Each session is bounded to 8,000 total tokens by default (`-MaxTotalTokens` can
change that limit); each turn is bounded to 512 output tokens and the model loop
is bounded to three turns. Cassette recording is enabled by default, with one
cassette per condition/session. The script prints the cassette directory and
report path.

To calculate cost, set both `PLUGPULL_EVAL_INPUT_PRICE_PER_MILLION` and
`PLUGPULL_EVAL_OUTPUT_PRICE_PER_MILLION` to the actual model prices before
running. The script never assumes token prices; without both values, cost is
reported as unavailable.

## Deterministic offline replay

Use the cassette directory printed by the live command:

```powershell
.\scripts\run_evals_v3_concurrency.ps1 `
    -Provider anthropic `
    -Model "claude-haiku-5-5" `
    -ReplayCassetteDir ".\artifacts\evals-v3\cassettes\anthropic-claude-haiku-5-5-YYYYMMDD-HHMMSS"
```

Replay does not instantiate a live model provider and does not require an API key.
Each cassette is bound to its original condition run ID and must be fully consumed.
Every replay creates fresh execution/run identities and fresh Oracle logical IDs, so
replaying the same cassette directory repeatedly against the same Oracle database
produces independently verifiable evidence rather than accumulating counts into an
old run. The model-facing ticket result is normalized, so Oracle UUIDs and timestamps
do not enter later model request fingerprints.

## Reports

The JSON report records per-session success, exact tool arguments, output assertion,
latency, token usage, cassette consumption, independent Oracle counts, PlugPull
runtime dispatch count, SQLite diagnostics and integrity verification, and the
direct-versus-protected comparison. A protected-ledger integrity failure fails the run.

Important metrics include:

- session success rate per condition
- provider requests and committed business effects
- duplicate effects from independent Oracle truth
- dispatching session count in the protected condition
- mean, p50, p95 and maximum session latency
- prompt/completion/total tokens and cost when both explicit token prices are supplied
- duplicate effects prevented and percentage reduction

The control condition intentionally creates duplicate support-ticket effects. Its
expected duplicates are a benchmark baseline, not a benchmark failure. The protected
condition must preserve exactly one provider-side effect.

## Scope and limitations

V3 currently benchmarks the bundled ticket-creation case with the SQLite runtime
backend and six concurrent sessions by default. It is a controlled concurrency
experiment, not a claim of universal exactly-once delivery. Results apply to the
recorded provider/model, prompt, workload, Oracle configuration, and runtime settings.
