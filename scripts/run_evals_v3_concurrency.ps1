[CmdletBinding()]
param(
    [ValidateSet("openai", "anthropic", "gemini")]
    [string]$Provider = "anthropic",
    [string]$Model = "",
    [string]$OracleUrl = "http://127.0.0.1:8765",
    [int]$Sessions = 6,
    [int]$ProviderDelayMs = 150,
    [int]$MaxTotalTokens = 8000,
    [string]$ReplayCassetteDir = "",
    [string]$ReportPath = ""
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $ProjectRoot

$Python = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $Python)) {
    throw "Project virtual environment not found: $Python"
}

if ([string]::IsNullOrWhiteSpace($Model)) {
    switch ($Provider) {
        "openai" { $Model = $env:PLUGPULL_OPENAI_MODEL }
        "anthropic" { $Model = $env:PLUGPULL_ANTHROPIC_MODEL }
        "gemini" { $Model = $env:PLUGPULL_GEMINI_MODEL }
    }
}
if ([string]::IsNullOrWhiteSpace($Model)) {
    throw "Pass -Model or set the provider's model environment variable."
}

$IsReplay = -not [string]::IsNullOrWhiteSpace($ReplayCassetteDir)
if (-not $IsReplay) {
    $Credential = switch ($Provider) {
        "openai" { $env:OPENAI_API_KEY }
        "anthropic" { $env:ANTHROPIC_API_KEY }
        "gemini" { if ($env:GEMINI_API_KEY) { $env:GEMINI_API_KEY } else { $env:GOOGLE_API_KEY } }
    }
    if ([string]::IsNullOrWhiteSpace($Credential)) {
        throw "The credential for provider '$Provider' is not set in this PowerShell session."
    }
}

try {
    $Health = Invoke-RestMethod -Uri ($OracleUrl.TrimEnd('/') + "/health") -Method Get -TimeoutSec 3
} catch {
    throw "Effect Oracle is not reachable at $OracleUrl. Start it in a separate terminal."
}

$RunStamp = Get-Date -Format "yyyyMMdd-HHmmss"
if ([string]::IsNullOrWhiteSpace($ReportPath)) {
    $ReportPath = ".\artifacts\evals-v3\reports\concurrent-execution-$Provider-$RunStamp.json"
}

$Arguments = @(
    "-m", "plugpull.evals", "concurrent",
    "--provider", $Provider,
    "--model", $Model,
    "--dataset", "concurrent_execution",
    "--sessions", $Sessions,
    "--oracle-url", $OracleUrl,
    "--report", $ReportPath,
    "--provider-delay-ms", $ProviderDelayMs,
    "--max-total-tokens", $MaxTotalTokens
)

if ($env:PLUGPULL_ORACLE_ADMIN_TOKEN) {
    $Arguments += @("--oracle-admin-token", $env:PLUGPULL_ORACLE_ADMIN_TOKEN)
}

$InputPrice = $env:PLUGPULL_EVAL_INPUT_PRICE_PER_MILLION
$OutputPrice = $env:PLUGPULL_EVAL_OUTPUT_PRICE_PER_MILLION
if ([string]::IsNullOrWhiteSpace($InputPrice) -xor [string]::IsNullOrWhiteSpace($OutputPrice)) {
    throw @"
Set both PLUGPULL_EVAL_INPUT_PRICE_PER_MILLION and
PLUGPULL_EVAL_OUTPUT_PRICE_PER_MILLION, or leave both unset.
"@
}
if (-not [string]::IsNullOrWhiteSpace($InputPrice)) {
    $Arguments += @(
        "--input-price-per-million", $InputPrice,
        "--output-price-per-million", $OutputPrice
    )
}

if ($IsReplay) {
    $Arguments += @("--replay-cassette-dir", $ReplayCassetteDir)
} else {
    $CassetteDir = ".\artifacts\evals-v3\cassettes\$Provider-$Model-$RunStamp"
    $Arguments += @("--record-cassette-dir", $CassetteDir)
    Write-Host "Recording V3 cassettes to: $CassetteDir" -ForegroundColor Cyan
}

Write-Host `
    "Running PlugPull Evals V3 with $Sessions concurrent sessions per condition..." `
    -ForegroundColor Cyan
& $Python @Arguments
if ($LASTEXITCODE -ne 0) {
    throw "Evals V3 failed with exit code $LASTEXITCODE. Inspect the report and session cassettes."
}
Write-Host "Evals V3 completed. Report: $ReportPath" -ForegroundColor Green
