# PlugPull Evals V2 — Output Assertion Fix

## Problem

The live `tool_selection` run correctly called `get_order` with `ORD-1042`,
received the sandbox result, and answered `Order ORD-1042 has a status of
**SHIPPED**.` The case nevertheless failed because `TaskSuccessScorer` compared
the natural-language final answer with an expected JSON object using strict JSON
equality.

## Changes

- Added an explicit `output_mode` to `EvalCase`.
- Preserved `exact_json` as the default and kept its canonical JSON equality
  semantics unchanged.
- Added `exact_text` for exact string equality.
- Added `contains` for case-insensitive, whole-token/phrase assertions on text.
  Every configured fragment must appear; substring matches inside a larger word
  do not count.
- Added `structured_fields` for deterministic subset matching of top-level
  fields in JSON objects.
- Updated the built-in order-status case to require both `ORD-1042` and
  `SHIPPED` in the final response.
- Added regression tests for matching, mismatching, invalid configurations,
  serialization round-trips, and failed agent traces.
- Documented the modes in `docs/EVALS_V2.md`.

`contains` is a deterministic literal assertion, not a semantic or relational
reasoner. It confirms that required identifiers/facts appear in the answer; it
does not understand negation or prove relationships between fragments. Use
`exact_json` or `structured_fields` when structured output is required.

## Validation performed

- Evals V1/V2-focused unit tests: **69 passed**.
- Full unit-test suite: **355 passed**.
- All five bundled datasets validated successfully.
- Python compile check: passed.
- Ruff and mypy were not run in the build environment because those tools were
  not installed there.
- No live Anthropic API evaluation was run as part of this patch validation.
  Re-run the live `tool_selection` case after applying the patch to confirm its
  report shows task success.

## Files in this patch

- `src/plugpull/evals/models.py`
- `src/plugpull/evals/scorers/defaults.py`
- `src/plugpull/evals/datasets/tool_selection.jsonl`
- `tests/unit/test_evals_v2_output_assertions.py`
- `docs/EVALS_V2.md`
- `EVALS-V2-OUTPUT-ASSERTIONS-PATCH-NOTES.md`
