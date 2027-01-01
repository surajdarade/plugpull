# PlugPull — Multi-step Crash Recovery V2

**Experiment:** `multi-step-crash-recovery-v2`  
**Pre-registration:** `experiments/multi-step-crash-recovery-v2.toml`  
**Status:** Implemented; local unit and integration validation passed. Target Windows benchmark evidence is pending.

## Objective

Verify that PlugPull preserves an already committed predecessor effect when a later dependent effect commits externally but the worker crashes before recording local completion. Competing workers remain active against the same durable run and SQLite ledger.

V1 crashed the refund step, reconciled it, and allowed a surviving worker to send the receipt. V2 moves the crash boundary to the receipt step: the winning worker first completes the refund normally, then the Oracle commits the receipt, and the winning process exits before PlugPull can persist the receipt's `COMMITTED` transition.

## Workload and fault sequence

Each worker is an independent OS process. All workers share one file-backed SQLite PlugPull ledger, one stable run ID, and stable business effect identities for two dependent steps:

1. `payments.refund` in `workflow/payments`.
2. `notifications.send_receipt` in `workflow/notifications`.

The controller starts all workers behind release gates. It releases the designated winner first. That worker must complete the refund through the normal `ManagedTool` lifecycle. It then claims the receipt effect and writes a synchronization marker from inside the receipt provider call, while it holds the receipt execution lease. The controller releases competing workers, which observe the committed refund and contend for the same receipt effect.

The Oracle's `kill_client_after_commit` fault is applied only to the winning receipt request. The Oracle commits the receipt and returns an explicit committed/kill-requested response. The worker validates that response, writes a crash marker, and invokes `os._exit(86)` before the provider call can return to `ManagedTool` and before PlugPull records local receipt completion.

The controller then:

1. Verifies Oracle truth contains exactly one committed refund request/effect. This is the completed predecessor and must remain unchanged.
2. Verifies Oracle truth contains exactly one committed receipt request/effect before local reconciliation.
3. Waits beyond the receipt worker's lease TTL, expires the stale lease, and confirms exactly one effect is `UNKNOWN`.
4. Looks up the receipt's stable logical identity at the independent Oracle and reconciles the receipt from `UNKNOWN` to `COMMITTED`.
5. Allows surviving workers to observe both committed effects and finish the two-step workflow.
6. Scores refund and receipt separately against Oracle truth and checks both ledger effects are `COMMITTED`.

## Independent verification and acceptance criteria

Oracle idempotency is configured to `ignore` and lookup is strong. Therefore, duplicate requests are not hidden by provider idempotency.

Each worker-count run passes only when:

- The designated winner first commits the refund normally, then hard-exits with code `86` after Oracle confirms receipt commit.
- Before receipt reconciliation, Oracle truth contains exactly one refund request/effect and exactly one receipt request/effect; both effects are `COMMITTED`.
- The crash marker's worker ID matches the sole receipt provider request's worker ID.
- Lease expiry transitions exactly one in-flight receipt effect to `UNKNOWN`.
- Strong lookup finds the committed receipt, and PlugPull reconciliation reaches `COMMITTED`.
- Every surviving competitor completes both workflow steps.
- No competitor dispatches another refund or receipt after the winning worker's crash and reconciliation.
- Oracle truth contains exactly one provider request and one committed effect for each logical step.
- The shared PlugPull ledger contains exactly two effects, both `COMMITTED`, and exactly two execution attempts (one refund attempt and one receipt attempt).
- Oracle configuration is restored after the run.

## Run

Start the Effect Oracle in a separate terminal:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run the benchmark from the repository root in another terminal:

```powershell
$RunDir = ".\artifacts\benchmark-runs\multi-step-crash-recovery-v2-windows"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --multi-step-crash-recovery-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261232

$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

The JSON report is `multi-step-crash-recovery-report.json` under `$RunDir`. The run appends one result record to `results/log.jsonl` and restores the Oracle's previous configuration in a `finally` path.

## Scope and limitations

- This is a framework-neutral `ManagedTool` test of two dependent business effects, not framework-specific parallel scheduling.
- The simulated Oracle returns an explicit post-commit kill marker. The worker then hard-exits before the local completion transition; this is a controlled reproduction of the provider-commit/ledger-completion gap.
- Lease expiry and receipt reconciliation are controller-driven. The competitors remain active but do not run an autonomous sweeper.
- The experiment is single-host and uses a shared SQLite WAL ledger. It does not prove Postgres or multi-host behavior, power-loss durability, or protection from malicious workers.
- It uses strong provider lookup. It does not imply safe recovery with eventual, stale, indeterminate, or unavailable provider lookup.
- One successful worker-count sweep is a correctness experiment, not a throughput characterization or a universal exactly-once claim.

## Validation record

- Unit suite: 219 passed.
- Concurrent effect-dispatch integration scenario: passed.
- Concurrent crash-recovery V1 regression scenario: passed.
- Multi-step receipt-crash V2 integration scenario: passed.
- Python compilation and Git whitespace checks: passed.
- Ruff and Mypy were unavailable in the implementation environment and were not claimed as passing.

The integration scenarios use an isolated Oracle and worker counts `2,3`; they check predecessor preservation, receipt reconciliation, one provider request per step, competitor completion, ledger state, and Oracle configuration restoration. Windows-specific empirical claims require a separate Windows run whose JSON report is retained under `artifacts/evidence/`.
