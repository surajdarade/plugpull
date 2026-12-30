# PlugPull Evals V2 — Real Model-Driven Evaluations

## Purpose and scope

Evals V2 runs the bundled evaluation cases against real model APIs with a
provider-neutral tool-calling loop. It supports OpenAI Responses, Anthropic
Messages, and Google Gemini Interactions. Tools execute only from an explicit
local allow-list and the included side-effect tools call PlugPull's simulated
Effect Oracle; they do not call real payment processors, mail providers, or
customer systems.

V2 measures a model-driven agent's tool choice, structured arguments, final
task output, safe recovery behavior, side effects, policy violations, token
usage, elapsed time, and optional cost. Provider requests are stateless where
supported and do not ask the provider to retain evaluation conversations. The independent Effect Oracle is the
source of truth for provider requests/effects; model-reported claims are not
accepted as evidence.

Final-output assertions are explicit and deterministic. `exact_json` (the
backward-compatible default) compares canonical JSON values; `exact_text`
compares strings exactly; `contains` requires every listed fragment to appear
as a whole token or phrase in a text response, case-insensitively; and
`structured_fields` checks a subset
of top-level fields in a JSON object. Natural-language cases should use
`contains` for required identifiers/facts, while structured-output cases should
retain `exact_json` or use `structured_fields`. These assertions do not use an
LLM judge.

V2 intentionally runs one model session per case. The `concurrent_execution`
dataset remains a specification and is reserved for the multi-session
orchestration and comparison work in Evals V3. V2 is not yet the baseline-versus-
PlugPull comparative benchmark: its bundled sandbox adapter calls the simulated
provider endpoints directly, so V3 can compare direct execution with
PlugPull-managed execution under equivalent tasks and failure schedules.

## Components

- `providers/`: synchronous, provider-specific HTTP clients and a normalized
  request/response protocol. Requests use the Python standard library; no
  provider SDK dependency is required.
- `adapters/model.py`: bounded model/tool loop, tool dispatch, normalized
  `AgentTrace`, token/cost accounting, and independent Oracle collection.
- `tools/registry.py`: explicit tool allow-list, basic JSON Schema validation,
  and off-event-loop execution for synchronous handlers.
- `tools/oracle_sandbox.py`: safe order lookup, simulated refund/receipt
  operations, and a pre-seeded ambiguous-refund recovery scenario. The fixture
  commits the refund in the Oracle and deliberately drops its response, then
  requires the model to reconcile the stable task-facing idempotency key.
- `providers/gemini.py`: stateless Gemini Interactions history. It resends the
  original input, all model-generated steps exactly as received, and each
  `function_result`, avoiding provider-side session state between cases.

## Security and safety boundaries

1. Use synthetic evaluation inputs only. Prompts and tool-call content are sent
   to the selected model provider under that provider's API terms.
2. The bundled tools are an allow-list. Unknown tools and invalid arguments are
   rejected and recorded as policy violations; no arbitrary Python execution,
   shell access, or unrestricted HTTP tool is exposed to the model.
3. The refund and receipt handlers call only the local simulated Effect Oracle.
   They are not wired to real customer, payment, or email accounts.
4. Keep API keys in environment variables or a secret manager. Never commit
   credentials, include them in reports, or paste them into benchmark evidence.
5. Provider API retries are disabled. Retrying a model request can add cost;
   automatically retrying a tool turn can repeat a side effect. Investigate an
   ambiguous result and use the reconciliation tool rather than blind replay.
6. Each evaluation receives a unique run ID. Oracle logical IDs and the
   recovery fixture's idempotency key are namespaced by run to prevent results
   from previous runs contaminating current evidence.

## Environment

Install the existing project extras and set exactly one provider credential in
this PowerShell session:

| Provider | Credential variable | API interface |
|---|---|---|
| OpenAI | `OPENAI_API_KEY` | Responses API |
| Anthropic | `ANTHROPIC_API_KEY` | Messages API; version `2026-10-21` |
| Gemini | `GEMINI_API_KEY` or `GOOGLE_API_KEY` | Interactions API, stateless mode |

The model ID is always supplied explicitly. PlugPull does not choose a model
alias or silently substitute a model if a requested model is unavailable.

Start the Effect Oracle in a separate PowerShell terminal:

```powershell
cd "$HOME\Documents\plugpull"
New-Item -ItemType Directory -Force .\artifacts\evals-oracle | Out-Null
$env:PLUGPULL_ORACLE_DB = "$PWD\artifacts\evals-oracle\oracle.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

If the Oracle is configured with an admin token, set
`PLUGPULL_ORACLE_ADMIN_TOKEN` in the evaluation terminal as well. Otherwise,
the local default configuration can be queried without an admin token.

## Validate datasets

```powershell
.\.venv\Scripts\python.exe -m plugpull.evals list

.\.venv\Scripts\python.exe -m plugpull.evals validate tool_selection
.\.venv\Scripts\python.exe -m plugpull.evals validate argument_extraction
.\.venv\Scripts\python.exe -m plugpull.evals validate multi_step_workflows
.\.venv\Scripts\python.exe -m plugpull.evals validate failure_recovery
```

`concurrent_execution` also validates, but cannot be run by the V2 single-session
CLI. It is held for V3.

## Run a model evaluation

Choose a model ID enabled for your provider account and set the matching API
key in the current process environment. Example for OpenAI:

```powershell
$RunId = Get-Date -Format "yyyyMMdd-HHmmss"
$Report = ".\artifacts\evals-v2\openai-tool-selection-$RunId.json"
New-Item -ItemType Directory -Force (Split-Path $Report) | Out-Null

.\.venv\Scripts\python.exe -m plugpull.evals run `
    --provider openai `
    --model "$env:PLUGPULL_OPENAI_MODEL" `
    --dataset tool_selection `
    --report $Report `
    --oracle-url http://127.0.0.1:8765

$ExitCode = $LASTEXITCODE
"EVAL_EXIT_CODE=$ExitCode"
```

Anthropic and Gemini use the same command with `--provider anthropic` or
`--provider gemini` and the matching `PLUGPULL_ANTHROPIC_MODEL` or
`PLUGPULL_GEMINI_MODEL` variable. The corresponding credential environment
variable must also be set.

Run the datasets separately so each produces an independent report:

```powershell
$Provider = "openai"
$Model = $env:PLUGPULL_OPENAI_MODEL
$RunId = Get-Date -Format "yyyyMMdd-HHmmss"

foreach ($Dataset in @(
    "tool_selection",
    "argument_extraction",
    "multi_step_workflows",
    "failure_recovery"
)) {
    $Report = ".\artifacts\evals-v2\$Provider-$Dataset-$RunId.json"
    New-Item -ItemType Directory -Force (Split-Path $Report) | Out-Null
    .\.venv\Scripts\python.exe -m plugpull.evals run `
        --provider $Provider `
        --model $Model `
        --dataset $Dataset `
        --report $Report `
        --oracle-url http://127.0.0.1:8765
    if ($LASTEXITCODE -ne 0) {
        throw "Evaluation failed: $Dataset (exit $LASTEXITCODE)"
    }
}
```

The argument-extraction dataset has a maximum-cost assertion. To run it, supply
both `--input-price-per-million` and `--output-price-per-million`, using the
actual price for the selected model and account tier. Values are USD per one
million tokens. Prices are never guessed or embedded in the code.

```powershell
--input-price-per-million <USD_PER_MILLION_INPUT_TOKENS> `
--output-price-per-million <USD_PER_MILLION_OUTPUT_TOKENS>
```

The CLI also supports `--max-turns`, `--max-tool-calls`, `--max-output-tokens`,
`--max-total-tokens`, and `--timeout`. The JSON report records the dataset and
model adapter identity, normalized tool calls, Oracle evidence, scorer output,
token usage, duration, and cost when explicit pricing is provided.

Every completed CLI evaluation appends an environment-stamped JSONL row to
`results/log.jsonl`. Use `--results-log <path>` to choose another log, or
`--no-results-log` only for an intentionally untracked diagnostic run. Failed
evaluations are logged too; do not delete them when a later run passes.

## Model-response cassette record/replay

Record each normalized model response while running a live provider evaluation:

```powershell
$Cassette = ".\artifacts\evals-v2\cassettes\anthropic-tool-selection.jsonl"
$Report = ".\artifacts\evals-v2\anthropic-tool-selection-record.json"
.\.venv\Scripts\python.exe -m plugpull.evals run `
    --provider anthropic `
    --model "$env:PLUGPULL_ANTHROPIC_MODEL" `
    --dataset tool_selection `
    --report $Report `
    --oracle-url http://127.0.0.1:8765 `
    --record-cassette $Cassette
```

Replay without a provider API key or model API request:

```powershell
$ReplayReport = ".\artifacts\evals-v2\anthropic-tool-selection-replay.json"
.\.venv\Scripts\python.exe -m plugpull.evals run `
    --provider anthropic `
    --model "$env:PLUGPULL_ANTHROPIC_MODEL" `
    --dataset tool_selection `
    --report $ReplayReport `
    --oracle-url http://127.0.0.1:8765 `
    --replay-cassette $Cassette
```

Cassettes bind the provider, model and stable evaluation run ID. Each provider
request is checked by a SHA-256 fingerprint over the complete normalized
conversation, tool schema, instructions and output-token limit. Replay fails on
any request drift, cassette exhaustion or unused responses. The file stores
normalized provider responses and request hashes; it intentionally does not
store raw prompts, request payloads, credentials, or raw provider response
objects. Generated response content (including tool-call arguments and any
Gemini provider steps) can still be sensitive, so cassettes are ignored by Git
by default.

For side-effecting datasets, replay against a **fresh Effect Oracle database**
with the same Oracle configuration. Cassettes preserve the run ID so logical
effect identifiers match, but the Oracle is independent mutable state and must
start from the same pre-run state. A replayed run is not evidence of another
live model evaluation; report live and replay runs separately.

The CLI refuses to overwrite an existing cassette. Use a new path for every
recording.

## Interpreting results

A zero exit code means all applicable deterministic checks passed for every
case in that dataset run. A non-zero exit code means at least one case failed;
inspect the report rather than treating a model response as a pass. In
particular:

- A correct-looking final answer does not pass if tool choice or arguments were
  wrong.
- Side-effect scores require independent Oracle evidence for the run-scoped
  logical IDs.
- An unavailable Oracle or inconsistent evidence fails closed.
- A model refusal, provider failure, token-budget stop, invalid tool request,
  or incomplete response is not a successful task completion.
- Cost scoring is meaningful only when both token prices are supplied and
  provider usage data is present.

V2 uses one case at a time by default. It does not estimate statistical
significance from a single run. For comparisons, preserve the full JSON reports,
use the exact same dataset version and model ID, and run multiple repetitions.

## Provider API references

- [OpenAI Responses function calling](https://developers.openai.com/api/docs/guides/function-calling)
- [Anthropic tool use](https://platform.claude.com/docs/en/agents-and-tools/tool-use/overview)
- [Gemini Interactions API and stateless function calling](https://ai.google.dev/gemini-api/docs/get-started)

## Current closeout status (2026-12-30)

The uploaded `work/agent-evals-v2-20261230` snapshot contains four preserved
Anthropic `tool_selection` reports for `claude-haiku-5-5`: three failed attempts
(two exposed a final-output assertion mismatch after successful tool selection;
one ended in a provider transport error) followed by one passing run. The
passing run completed 1/1 cases with all applicable deterministic scorers
passing. Its report records 2,044 total tokens, USD 0.0002356 reported cost,
and 1,934.4 ms case duration. All five bundled datasets validate locally.

The following live runs remain required for V2 closeout: `argument_extraction`,
`multi_step_workflows`, and `failure_recovery`.
`concurrent_execution` remains reserved for V3. The original blueprint's
approximately 30-case adversarial evaluation set is not yet implemented; the
four base V2 datasets are not a substitute for that coverage. Provider response
cassette record/replay and automatic run-log appending are now supported, but
those capabilities still need a demonstrated record/replay execution in the
project environment.

`scripts/run_evals_v2_closeout.ps1` runs the four V2 datasets in sequence,
including the three remaining datasets, preserving every report and appending
run records. Set both token-price environment variables to the current rates
for the selected model before running because `argument_extraction` has a
maximum-cost acceptance assertion.

## V2 limitations and V3

- The included adapters call models directly through provider APIs; they do not
  yet instrument each existing LangGraph, OpenAI Agents SDK, or MCP integration
  as an end-to-end framework benchmark.
- V2 runs single-agent sessions, not synchronized multi-agent concurrency.
- The Oracle sandbox is simulated and is not a substitute for production
  payment/email integration testing.
- V2 does not yet compare bare-agent execution against PlugPull-managed effect
  execution under identical failure injection. This is the central goal of
  Evals V3.
- No LLM-as-judge scorer is used. Task correctness, tool arguments, effect
  counts, and safety evidence are scored deterministically wherever possible.
