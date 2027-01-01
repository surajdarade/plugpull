# PlugPull Evals V2 — Closeout Patch

## Scope

This patch closes repository-side Evals V2 evidence and reproducibility gaps. It does not mark Evals V2 complete: three live provider datasets and the dedicated adversarial suite remain to be executed/implemented.

## Changes

- Added JSONL model-response cassette recording and deterministic replay.
  - Cassettes bind provider, model, and stable evaluation `run_id`.
  - Each response is paired with a SHA-256 fingerprint of the normalized request.
  - Replay rejects provider/model drift, request drift, exhaustion, and unused responses.
  - Replay constructs no live provider and requires no model API key.
  - Raw prompts, request payloads, credentials, and raw provider response objects are not persisted. Generated response content and provider steps may still be sensitive.
  - Existing cassette paths are never overwritten.
- Added explicit stable `run_id` support to `EvaluationRunner`, allowing side-effect logical IDs to stay aligned during cassette replay.
- Added CLI flags `--record-cassette`, `--replay-cassette`, `--results-log`, and `--no-results-log`.
- Completed evaluation CLI runs now append environment-stamped rows to `results/log.jsonl`, including failed model runs and replay failures.
- Added `scripts/run_evals_v2_closeout.ps1` to execute the four V2 datasets sequentially, preserving reports and run-log entries. It requires provider credentials, a running local Oracle, and explicit token prices for `argument_extraction`.
- Registered the four existing Anthropic `tool_selection` attempts in `results/log.jsonl`: three failed attempts and the final passing attempt.
- Updated `experiments/evals-v2.toml` to `partial-live-validation`, with the one passed dataset and three live pending datasets explicitly identified.
- Documented cassette usage, replay state requirements, results logging, and current V2 closeout status.
- Added tests for cassette round-trip, request fingerprint mismatch, cassette completeness, overwrite protection, provider/model binding, malformed files, and stable run IDs.

## Validation performed in the patch environment

- Full unit suite: **362 passed**.
- Focused Evals V1/V2 suite after final changes: **81 passed**.
- All five bundled datasets: schema validation passed.
- Python compile check: passed.
- `git diff --check`: passed.
- Ruff and mypy were not available in the patch environment; those gates must be run in the project virtual environment.
- No live provider call was made while validating this patch.

## Remaining V2 acceptance work

1. Run `argument_extraction` with the current, explicitly configured model token prices.
2. Run `multi_step_workflows`.
3. Run `failure_recovery` against a clean, isolated Oracle state.
4. Demonstrate one cassette record/replay cycle, using a fresh Oracle database for replay of side-effecting datasets.
5. Implement and execute the approximately 30-case adversarial set required by blueprint section 15.2, or record an explicit approved scope reduction.
6. Update the experiment status only after the acceptance work above has been evidenced.

`concurrent_execution` remains reserved for Evals V3.
