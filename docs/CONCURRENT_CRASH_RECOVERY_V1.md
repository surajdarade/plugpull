# PlugPull — Concurrent Crash Recovery V1

**Experiment:** `concurrent-crash-recovery-v1`  
**Pre-registration:** `experiments/concurrent-crash-recovery-v1.toml`  
**Status:** Implemented; local integration validation passed. Target-machine benchmark evidence is pending.

## Objective

Verify that PlugPull preserves effect safety when the worker that owns a business-effect lease crashes at the provider-commit boundary while other independent workers are competing for the same logical workflow.

This extends Concurrent Effect Dispatch V1. The earlier experiment proved same-effect dispatch suppression while all workers remained alive. This experiment adds a crash of the lease owner, explicit lease expiry, independent provider reconciliation, and continuation of the next workflow step by a surviving worker.

## Workload and fault sequence

Each worker is an independent OS process. They share one file-backed SQLite PlugPull ledger and the same stable run ID and business-effect keys. One designated worker is released first and acquires the refund lease. It writes a synchronization marker while it holds that lease, then pauses briefly. The controller releases the competing workers while the refund remains `EXECUTING`.

The designated worker calls the independent Effect Oracle with the `kill_client_after_commit` fault. The Oracle commits the refund in its own database and responds with its explicit committed/kill-requested signal. The worker validates that signal and calls `os._exit(86)` before control can return to `ManagedTool` and before PlugPull can persist the local `COMMITTED` transition. Competing workers remain alive and continue polling the same durable refund identity.

The controller then:

1. Verifies from Oracle admin truth that the refund committed exactly once before recovery.
2. Waits beyond the winning worker's lease TTL.
3. Expires the stale execution, invalidating its old fence and moving the effect to `UNKNOWN`.
4. Looks up the stable logical effect identity at the independent Oracle.
5. Reconciles `UNKNOWN` to `COMMITTED` using the normal `EffectRuntime.reconcile_lookup` path.
6. Allows surviving workers to observe the committed refund and continue to the receipt step.
7. Scores refund and receipt independently against Oracle truth and checks the final PlugPull ledger.

## Independent verification

The Oracle is configured with `idempotency_mode=ignore` and strong lookup. The `kill_client_after_commit` fault is applied only to the designated winner's refund request. Provider-side idempotency therefore cannot hide a duplicate refund. The receipt call is made normally, also with Oracle idempotency disabled.

Each worker-count run passes only when all of the following hold:

- The designated winner terminates with exit code `86` after a response explicitly confirms that the Oracle committed the refund.
- Before reconciliation, Oracle truth contains exactly one refund request and one committed refund effect.
- Lease expiry moves exactly one in-flight refund into `UNKNOWN`.
- Strong Oracle lookup returns `FOUND` with one committed effect, and PlugPull reconciliation reaches `COMMITTED`.
- Every surviving competitor completes both workflow steps.
- Oracle truth contains exactly one request and one committed effect for the refund, and exactly one request and one committed effect for the receipt.
- Exactly one surviving worker dispatches the receipt.
- The shared PlugPull ledger contains exactly two effects, both `COMMITTED`, and exactly two attempts (the crashed refund attempt and the receipt attempt).
- The Oracle's original configuration is restored after the benchmark.

## Run

Start the Effect Oracle in a separate terminal:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
python -m plugpull.sim.oracle
```

Run the benchmark from the repository root in another terminal:

```powershell
$RunDir = ".\artifacts\benchmark-runs\concurrent-crash-recovery-v1-windows"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --concurrent-crash-recovery-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261231

$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

The run writes `concurrent-crash-recovery-report.json` under `$RunDir` and appends a record to `results/log.jsonl`. The report contains per-level worker results, pre-reconciliation Oracle truth, lease expiry and reconciliation timing, final refund/receipt truth, ledger states, and suppression counts. Each execution uses fresh unique logical identities and does not reset Oracle history. The Oracle configuration is restored in a `finally` path.

## Scope and limitations

- This is a framework-neutral `ManagedTool` test of the shared PlugPull runtime boundary, not a framework-specific parallel scheduling benchmark.
- The Oracle's kill-client-after-commit fault provides an explicit committed response marker; the worker then performs a hard process exit with `os._exit(86)`. This establishes the provider-commit/local-ledger-completion gap without relying on a timing-only kill.
- Lease expiry and reconciliation are controller-driven. The competing workers remain active but do not run their own background sweeper in this experiment.
- The experiment is single-host and uses a shared SQLite WAL ledger. It does not prove Postgres, multi-host, power-loss, or malicious-worker guarantees.
- It uses a strong provider lookup contract. Unsupported or ambiguous provider lookup must remain fail-closed and is covered by separate fault-matrix tests.
- Results are host- and run-specific. Do not generalize latency or throughput from a single worker-count sweep, and do not claim universal exactly-once delivery.

## Validation record

The local integration test starts an isolated Oracle, runs worker counts `2,3`, confirms a hard exit of the winning process, verifies `UNKNOWN` lease expiry and provider-truth reconciliation, and checks that each survivor completes the receipt workflow. The test also verifies that Oracle configuration is restored. Target Windows benchmark results must be recorded from a separate run before making Windows-specific empirical claims.
