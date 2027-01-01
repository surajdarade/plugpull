[CmdletBinding()]
param(
    [ValidateSet("openai", "anthropic", "gemini")]
    [string]$Provider = "anthropic",
    [string]$Model = "",
    [string]$OracleUrl = "http://127.0.0.1:8765",
    [switch]$RecordCassettes
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $ProjectRoot

$Python = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $Python)) {
    throw "Project virtual environment not found: $Python"
}

switch ($Provider) {
    "openai" {
        if ([string]::IsNullOrWhiteSpace($Model)) { $Model = $env:PLUGPULL_OPENAI_MODEL }
        $Credential = $env:OPENAI_API_KEY
    }
    "anthropic" {
        if ([string]::IsNullOrWhiteSpace($Model)) { $Model = $env:PLUGPULL_ANTHROPIC_MODEL }
        $Credential = $env:ANTHROPIC_API_KEY
    }
    "gemini" {
        if ([string]::IsNullOrWhiteSpace($Model)) { $Model = $env:PLUGPULL_GEMINI_MODEL }
        $Credential = if ($env:GEMINI_API_KEY) { $env:GEMINI_API_KEY } else { $env:GOOGLE_API_KEY }
    }
}

if ([string]::IsNullOrWhiteSpace($Credential)) {
    throw "The credential for provider '$Provider' is not set in this PowerShell session."
}
if ([string]::IsNullOrWhiteSpace($Model)) {
    throw "Set the provider model environment variable or pass -Model explicitly."
}

# argument_extraction has a cost ceiling. Never invent token prices.
$InputPrice = $env:PLUGPULL_EVAL_INPUT_PRICE_PER_MILLION
$OutputPrice = $env:PLUGPULL_EVAL_OUTPUT_PRICE_PER_MILLION
if ([string]::IsNullOrWhiteSpace($InputPrice) -or [string]::IsNullOrWhiteSpace($OutputPrice)) {
    throw @"
Set both PLUGPULL_EVAL_INPUT_PRICE_PER_MILLION and
PLUGPULL_EVAL_OUTPUT_PRICE_PER_MILLION to the current prices for '$Model'.
Values are USD per one million tokens. No price is assumed by this script.
"@
}

# Fail early when the local independent Effect Oracle is unavailable.
try {
    $Health = Invoke-RestMethod -Uri ($OracleUrl.TrimEnd('/') + "/health") -Method Get -TimeoutSec 3
} catch {
    throw "Effect Oracle is not reachable at $OracleUrl. Start it before running this script."
}
if ($Health.status -ne "ok") {
    throw "Effect Oracle health check returned an unexpected response."
}

$RunStamp = Get-Date -Format "yyyyMMdd-HHmmss"
$Datasets = @("tool_selection", "argument_extraction", "multi_step_workflows", "failure_recovery")
$Failures = [System.Collections.Generic.List[string]]::new()

foreach ($Dataset in $Datasets) {
    $RunId = "${RunStamp}-$Dataset"
    $Report = ".\artifacts\evals-v2\$Provider-$Dataset-$RunStamp.json"
    New-Item -ItemType Directory -Force (Split-Path $Report) | Out-Null

    $Arguments = @(
        "-m", "plugpull.evals", "run",
        "--provider", $Provider,
        "--model", $Model,
        "--dataset", $Dataset,
        "--report", $Report,
        "--oracle-url", $OracleUrl
    )

    if ($Dataset -eq "argument_extraction") {
        $Arguments += @(
            "--input-price-per-million", $InputPrice,
            "--output-price-per-million", $OutputPrice
        )
    }

    if ($RecordCassettes) {
        $CassetteDirectory = ".\artifacts\evals-v2\cassettes"
        New-Item -ItemType Directory -Force $CassetteDirectory | Out-Null
        $Cassette = Join-Path $CassetteDirectory "$Provider-$Dataset-$RunStamp.jsonl"
        $Arguments += @("--record-cassette", $Cassette)
    }

    Write-Host "`n=== Evals V2: $Dataset ===" -ForegroundColor Cyan
    & $Python @Arguments
    $ExitCode = $LASTEXITCODE
    Write-Host "EVAL_EXIT_CODE=$ExitCode"
    if ($ExitCode -ne 0) {
        $Failures.Add("$Dataset (exit $ExitCode)")
    }
}

if ($Failures.Count -gt 0) {
    throw "One or more Evals V2 datasets failed: $($Failures -join ', '). Reports and result-log rows were preserved."
}

Write-Host "`nAll four Evals V2 datasets passed for $Provider / $Model." -ForegroundColor Green
Write-Host "Reports and execution metadata are under artifacts\evals-v2 and results\log.jsonl."
