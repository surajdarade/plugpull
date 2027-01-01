# PlugPull B2 — independent analysis of v1.1 raw evidence

**Experiment:** `sqlite-prepare-latency-v1-1`  
**Source commits:** before `54e0aa19026ee38a7181fd565e6282754f681669`; after `fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2`  
**Environment:** Windows 11 build 26300; CPython 3.14.3; SQLite 3.50.4; Intel Core Ultra 5 135H (14 cores / 18 logical processors); WD PC SN5000S NVMe; Balanced power plan.  
**Protocol result:** `protocol_valid=false`.

## Executive finding

The raw evidence confirms the structural optimization: four `BEGIN IMMEDIATE` acquisitions per successful `prepare()` before `fb47949`, versus one after it. All 30 sequential workloads completed fully on both revisions. The concurrent workload recorded five SQLite `database is locked` failures before and one after. The v1.1 protocol therefore remains invalid as a fully successful 30-pair experiment, and the raw failures must remain visible.

The latency data nevertheless show a consistent exploratory improvement. Scenario-specific recalculation uses the measurements actually recorded in each workload, rather than excluding an otherwise successful sequential workload merely because the separate concurrent workload failed in the same worker report. The latency figures below are diagnostic results, not a protocol-valid final benchmark claim.

## Validation of raw reports

- 60 report files are present: 30 before and 30 after.
- Every report's actual commit matches its expected commit.
- All reports use Windows 11 build 26300, CPython 3.14.3 and SQLite 3.50.4.
- All schema fingerprints match.
- All 60 sequential scenarios have 1,800/1,800 successful measured calls, no errors and the expected transaction-count assertion.
- Before: 25 worker reports `completed`, 5 `completed_with_failures`.
- After: 29 worker reports `completed`, 1 `completed_with_failures`.
- All six errors are `OperationalError: database is locked`, each affecting one concurrent prepare.
- Concurrent successes: before 59,995/60,000; after 59,999/60,000.

## Structural transaction counts

| Workload / revision | Successful prepares | `BEGIN IMMEDIATE` count | Expected count |
|---|---:|---:|---:|
| Sequential before | 54,000 | 216,000 | 216,000 |
| Sequential after | 54,000 | 54,000 | 54,000 |
| Concurrent before | 59,995 | 239,991 | 240,000 |
| Concurrent after | 59,999 | 60,000 | 60,000 |

The sequential workload independently confirms exactly 4 versus 1 begins per successful prepare across all 30 runs. The concurrent counts confirm the same intended ratio in successful runs; partial failed attempts are retained and explain why the before total is nine begins below its all-success expectation and the after total equals its expectation despite one failed prepare.

## Scenario-specific latency recalculation

Values are medians of per-repeat metrics, in milliseconds, except throughput. Percentiles are nearest-rank per the benchmark implementation. All successful per-call latency samples are retained in the raw JSON; failed operations are reported separately and do not have a successful-call latency sample.

### Sequential — 30/30 paired workloads fully successful

| Metric | Before | After | Comparison |
|---|---:|---:|---:|
| p50 | 39.6215 ms | 13.78135 ms | 2.875x; 65.22% lower |
| p95 | 59.24365 ms | 23.86250 ms | 2.483x; 59.72% lower |
| p99 | 74.12920 ms | 29.91450 ms | 2.478x; 59.65% lower |
| Mean | 40.41925 ms | 14.95529 ms | 2.703x; 63.00% lower |
| Throughput | 24.7325 ops/s | 66.7879 ops/s | 2.700x |

Paired bootstrap for the repeat-level p50 ratio `median(before p50) / median(after p50)`: **2.8750x**, 95% percentile CI **[2.3381, 3.1347]**, 30 paired repeats, 20,000 resamples, seed 20270101.

### Concurrent — 30/30 reports contain successful-call latency metrics

| Metric | Before | After | Comparison |
|---|---:|---:|---:|
| p50 | 12.97050 ms | 4.333925 ms | 2.993x; 66.59% lower |
| p95 | 213.52390 ms | 63.63310 ms | 3.356x; 70.20% lower |
| p99 | 1,332.50435 ms | 609.94545 ms | 2.185x; 54.23% lower |
| Mean | 73.64206 ms | 29.73284 ms | 2.477x; 59.63% lower |
| Throughput | 90.4267 ops/s | 203.3335 ops/s | 2.249x |

These repeat-level latency metrics include the successful calls from every report (including the six reports with one failed concurrent call); the unsuccessful calls are not counted as successful latency samples and are separately reported above. Paired bootstrap for p50: **2.9928x**, 95% percentile CI **[2.3767, 3.8603]**, 30 paired repeats, 20,000 resamples, seed 20270101.

### Sensitivity: only fully successful concurrent pairs

Restricting to the 24 repeat indices where both entire worker reports completed gives p50 ratio **3.0764x**, 95% CI **[2.2776, 3.5395]**. This is a sensitivity analysis only; it is not the primary all-successful-call scenario-specific summary.

## Reporting defect found in the generated summary

The v1.1 summary aggregation gates each scenario on the overall worker report's `status == "completed"`. That causes a failure in the concurrent scenario to exclude the separately successful sequential scenario from the sequential aggregate. It reports only 25 before and 29 after sequential repeats even though all 30 sequential workloads per revision succeeded.

For concurrent data, the same gate excludes the 1,999 successful samples in each failed report from the repeat-level aggregation. The preregistration says to report sequential and concurrent separately, preserve failed calls and report 30 repeat-level metrics. The raw data permits scenario-specific analysis; the generated `summary.json` should remain untouched as original run output, while a clearly labelled derived analysis should be added separately. Do not rewrite the raw reports or the original summary.

## Environment metadata limitation

`environment.json` and `summary.json` still contain the literal placeholders:

- `REPLACE WITH ACTUAL ANTIVIRUS STATUS`
- `REPLACE WITH ACTUAL OBSERVED BACKGROUND LOAD`

Do not retroactively guess these values. They should be documented as unrecorded/unknown. CPU, disk, OS, Python, SQLite and power-plan fields were captured.

## Conclusions and claim gate

1. **Supported structural claim:** consolidation reduced writer-lock acquisition transactions from four to one per successful `prepare()` (75% fewer), verified by SQLite trace callbacks in all sequential runs and the concurrent runs' observed counts.
2. **Exploratory latency evidence:** p50 was about 2.88x faster sequentially and about 2.99x faster concurrently using scenario-specific metrics from all 30 reports. Both paired bootstrap intervals exclude 1.0.
3. **Protocol invalidity:** six concurrent prepare calls failed with `database is locked` (five before, one after). The experiment must continue to be labelled `protocol_valid=false`; do not claim that the optimization eliminates lock failures or that the protocol passed.
4. **No silent cleanup:** retain the six failed worker JSON files, all other raw reports, original manifest, environment and summary. Any new benchmark must be preregistered as a new experiment version/run ID.
