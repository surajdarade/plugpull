# Prepare Latency v1.1 — pre-registered SQLite comparison

**Status: pre-registered; no v1.1 benchmark measurements have been collected.**


## Revision history and preservation of the v1.0 pilot

The first v1.0 attempt on 2027-01-01 was stopped by the operator with Ctrl+C during `before` repeat 11. Ten paired repeats (before 1–10 and after 1–10) completed; `before` repeat 11 was interrupted while the concurrent SQLite workload was active. The worker received `KeyboardInterrupt` while joining threads, then Windows raised `PermissionError [WinError 32]` during temporary-directory cleanup because a SQLite file was still open. No v1.0 summary or final comparison was produced. Those partial reports are pilot data only and are excluded from the v1.1 analysis. Preserve the entire v1.0 output directory outside the active v1.1 output path; do not delete or merge its reports into v1.1.

Version 1.1 has a distinct experiment ID and output directory. The measured workload, repeat count, warmup, SQLite settings, interleaving order, timing method, percentile definitions, transaction-count assertions and bootstrap method are unchanged. The operational changes are: (1) the parent prints a worker start line and a 15-second heartbeat; (2) each worker starts in a separate Windows process group so Ctrl+C is handled by the orchestrator rather than interrupting worker threads; (3) the orchestrator terminates the active child, records an `interrupted` report, preserves its scratch directory, writes an incomplete summary and appends a log row; and (4) paired bootstrap calculation joins reports by repeat index so an interrupted run can be summarized without assuming equal before/after report counts.

A v1.1 run is valid only when all 30 before/after pairs complete, all transaction-count assertions pass, no worker errors occur, and environment/schema parity holds. If Ctrl+C is used, v1.1 records an interrupted run and returns a non-zero exit code. It does not resume or rerun a repeat.

## Question

What is the measured latency and throughput difference in `EffectRuntime.prepare()` between:

- **Before:** parent of `fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2` (`54e0aa19026ee38a7181fd565e6282754f681669`).
- **After:** `fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2` (`Optimize atomic effect preparation transactions`).

The code change consolidates the runtime's prior sequence (`begin_run`, `record_intent`, `record_policy_decision`, and a second `record_intent` readback) into `Storage.prepare_effect()`. This experiment measures the complete public `EffectRuntime.prepare()` call, not a hand-written SQL microbenchmark.

## Hypothesis and interpretation

The structural hypothesis is four `BEGIN IMMEDIATE` writer-reservation transactions per `prepare()` call before the change and one after it. The benchmark independently counts actual SQL transaction starts through `sqlite3.Connection.set_trace_callback`; it does not infer the count from implementation source.

The performance hypothesis is that the after revision lowers sequential and concurrent prepare latency. A lower after latency is not presumed. Report the data even when it is flat or worse.

For the p50 comparison, define the ratio as:

`median(repeat p50 before) / median(repeat p50 after)`

A ratio above 1 favours the after revision. A paired bootstrap 95% percentile confidence interval that includes 1.0 is reported as **no clear difference**. Do not describe a statistically inconclusive result as an improvement.

## Frozen protocol

This protocol is fixed before measurement. The script intentionally does not expose workload-size or repeat-count tuning flags. Version 1.1 changes orchestration visibility and interruption handling only; measured workloads and constants are unchanged from the v1.0 preregistration.

| Setting | Frozen value |
|---|---:|
| Repeats per revision | 30 |
| Order | Before, after for each repeat index; repeat 1 through 30 |
| Sequential prepares per repeat | 2,000 |
| Sequential warmup | First 200 calls discarded |
| Sequential measured calls | 1,800 |
| Concurrent workload | 8 threads × 250 prepares = 2,000 measured calls |
| Concurrent warmup | 200 sequential prepares, not measured |
| SQLite journal mode | WAL |
| SQLite synchronous | FULL (`PRAGMA synchronous=2`) |
| SQLite busy timeout | 5,000 ms, through `sqlite3.connect(timeout=5.0)` |
| SQLite settle window | 30 seconds (same constructor value in both revisions) |
| Maximum attempts | 5 (same constructor value in both revisions) |
| Runtime lease TTL | 30 seconds (same value in both revisions) |
| Bootstrap samples | 20,000 paired resamples |
| Bootstrap seed | 20270101 |

Each repeat and each workload uses a fresh SQLite database on the same local volume as the evidence directory. Schema DDL is fingerprinted and compared across both revisions. The workload uses distinct effect keys, the same effect specification shape, one stable run ID per workload, the same ALLOW policy, and the same runtime/storage constructor settings.

The benchmark records per-call latency with `time.perf_counter_ns()`. Effect-spec construction and SQLite schema initialization are outside the measured interval. p50 is the median; p95/p99 use the nearest-rank definition. The sequential p50/p95/p99/mean/max and throughput are computed from the 1,800 measured calls. The concurrent latency distribution contains all successful calls; concurrent throughput uses the wall-clock interval from release of the worker start event until all eight workers finish.

For the concurrent workload, transaction count is checked in aggregate: expected `8 × 250 × 4` before and `8 × 250 × 1` after. For the sequential workload, the trace callback count is checked both per call and in aggregate. Any mismatch or failed prepare is retained in the raw report and marks the protocol invalid; it is not silently discarded.

## Controlled environment

Both worktrees must run on the same Windows machine, local drive, power plan and host session. Each revision has its own Python virtual environment and worker process. The Python version and linked SQLite library version must match exactly or the run is rejected before measurement. The script records Windows build, CPU model, logical core count, drive and disk information where PowerShell can retrieve them, active power plan, Python version, and SQLite version. The operator must record the antivirus state and background-load observation as command-line notes.

Do not disable antivirus/security software to improve results. Close deliberately CPU- or disk-intensive workloads before starting, avoid interacting with the machine while the benchmark runs, and record any unavoidable background activity accurately. Do not change the Windows power plan between revisions.

## Worktree preparation

Run from the repository root on `main`, after this v1.1 script and document have been committed and the working tree is clean. The short commit must resolve to the expected full SHA shown above.

```powershell
# Confirm the optimization commit is available locally.
git cat-file -e fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2^{commit}

# Create detached, isolated source trees. These paths are siblings of the main repo.
git worktree add --detach ..\plugpull-b2-before 54e0aa19026ee38a7181fd565e6282754f681669
git worktree add --detach ..\plugpull-b2-after fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2

# Give each source tree its own venv using the same installed Python version.
py -3.14 -m venv ..\plugpull-b2-before\.venv
py -3.14 -m venv ..\plugpull-b2-after\.venv

# Confirm both interpreters are the same exact version.
..\plugpull-b2-before\.venv\Scripts\python.exe --version
..\plugpull-b2-after\.venv\Scripts\python.exe --version
```

The benchmark imports PlugPull directly from each worktree's `src/` directory. The code path under test uses only the Python standard library, so no package-index access or shared installed PlugPull package is required. The virtual environments remain isolated and use their respective worktree source trees.

## Execution

Run the orchestrator with the main repository's Python. Replace the antivirus/background notes with truthful observations before execution.

```powershell
.\.venv\Scripts\python.exe .\benchmarks\prepare_latency_v1_1.py `
    --output-dir .\artifacts\benchmark-runs\prepare-latency-v1-1 `
    --before-root ..\plugpull-b2-before `
    --after-root ..\plugpull-b2-after `
    --before-python ..\plugpull-b2-before\.venv\Scripts\python.exe `
    --after-python ..\plugpull-b2-after\.venv\Scripts\python.exe `
    --antivirus-note "[Record the active antivirus and protection state]" `
    --background-load-note "[Record observed background load; do not claim idle unless observed]"
```

The orchestrator verifies the source commit and clean state of both worktrees, confirms equal Python and SQLite versions, then runs 30 interleaved pairs. Each worker is a separate process using the corresponding worktree's Python executable. The parent prints each worker start, a 15-second running heartbeat, and its completion time and operation/transaction counts. These messages are emitted by the parent process and do not add instrumentation inside the measured `prepare()` calls. A worker is not automatically rerun after a failure or timeout. Every attempted repeat produces an individual JSON record, including error details when applicable. Ctrl+C is handled by the parent: it terminates only the active worker, records the interruption, preserves any scratch directory, writes an incomplete summary and appends an interrupted-run row. It does not affect or overwrite completed reports.

## Raw evidence and append-only log

The run writes:

- `artifacts/benchmark-runs/prepare-latency-v1-1/environment.json` — host details and operator notes.
- `artifacts/benchmark-runs/prepare-latency-v1-1/manifest.json` — frozen protocol, exact command, commits and start metadata.
- `artifacts/benchmark-runs/prepare-latency-v1-1/before-repeat-NNN.json` — raw per-call nanosecond arrays, transaction counts, metrics and errors for each before repeat.
- `artifacts/benchmark-runs/prepare-latency-v1-1/after-repeat-NNN.json` — corresponding after records.
- `artifacts/benchmark-runs/prepare-latency-v1-1/summary.json` — median-of-repeats, min/max ranges, paired bootstrap intervals and execution validity.

Each per-repeat file is written as soon as that worker finishes. The SQLite databases are temporary and deleted after each worker. The JSON evidence files are retained and must be committed. The script appends exactly one summary row to `results/log.jsonl` when the schedule finishes or is interrupted. An interrupted row is explicitly marked incomplete; it is not a valid benchmark result. The log row is append-only; never rewrite previous rows.

The benchmark's `protocol_valid` flag means all scheduled runs completed without errors, the expected transaction counts were observed, and Python/SQLite/schema parity held. It does **not** mean the performance hypothesis was supported. That conclusion comes only from the paired bootstrap interval.

## Reporting rules

Report sequential and concurrent results separately. For each revision and workload, report:

- p50, p95, p99, max, mean and throughput for each repeat;
- median of the 30 repeat-level metrics;
- minimum and maximum across the 30 repeats;
- actual `BEGIN IMMEDIATE` statements and transactions per prepare;
- paired p50 ratio before/after and its 95% bootstrap confidence interval.

Do not remove outliers, failed calls or inconvenient repeats. If a repeat fails, retain the raw failure and mark the experiment accordingly. Do not rerun a failed repeat under the same experiment identifier. If an environmental problem makes a new experiment necessary, pre-register a new version/run ID and retain this attempt.

Do not tune busy timeout, WAL settings, synchronous mode, payload, thread count, warmup, run order or repeat count after seeing results. Do not turn a reduction in transaction count into a latency percentage unless the measured latency distribution supports it. The structural `4 → 1` result and the latency result are separate findings.

## Resume claim gate

The statement “four writer-lock acquisitions to one” is supportable only if the trace callback reports exactly four versus one `BEGIN IMMEDIATE` per successful preparation in both workloads. A latency improvement claim is supportable only if the result table and paired interval justify it. If the 95% interval includes 1.0, explicitly state that the observed difference is inconclusive on this host.
