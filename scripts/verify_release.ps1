
$ErrorActionPreference = "Stop"

$RepositoryRoot = Split-Path -Parent $PSScriptRoot
$Python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$ImportLinter = Join-Path $RepositoryRoot ".venv\Scripts\lint-imports.exe"

$Passed = [System.Collections.Generic.List[string]]::new()
$Skipped = [System.Collections.Generic.List[string]]::new()

if (-not (Test-Path $Python)) {
    throw "Project virtual environment not found at $Python. Create .venv and install .[dev,oracle] first."
}

if (-not (Test-Path $ImportLinter)) {
    throw "Import-linter executable not found at $ImportLinter. Install the dev extra first."
}

Push-Location $RepositoryRoot

try {
    # ---------------------------------------------------------
    # Core quality checks and complete locally available tests
    # ---------------------------------------------------------

    $PythonChecks = @(
        @{ Name = "Ruff lint"; Arguments = @("-m", "ruff", "check", ".") },
        @{ Name = "Ruff format"; Arguments = @("-m", "ruff", "format", "--check", ".") },
        @{ Name = "Mypy"; Arguments = @("-m", "mypy") },
        @{ Name = "Full test suite"; Arguments = @("-m", "pytest", "-q") }
    )

    foreach ($Check in $PythonChecks) {
        Write-Host "`n===== $($Check.Name) =====" -ForegroundColor Cyan

        & $Python @($Check.Arguments)

        if ($LASTEXITCODE -ne 0) {
            throw "$($Check.Name) failed with exit code $LASTEXITCODE"
        }

        $Passed.Add($Check.Name)
    }

    # ---------------------------------------------------------
    # Import architecture
    # ---------------------------------------------------------

    Write-Host "`n===== Import architecture =====" -ForegroundColor Cyan

    & $ImportLinter

    if ($LASTEXITCODE -ne 0) {
        throw "Import architecture check failed with exit code $LASTEXITCODE"
    }

    $Passed.Add("Import architecture")

    # ---------------------------------------------------------
    # PostgreSQL conformance
    # ---------------------------------------------------------

    if ($env:PLUGPULL_TEST_POSTGRES_DSN) {
        Write-Host "`n===== PostgreSQL conformance =====" -ForegroundColor Cyan

        & $Python -m pytest `
            tests\conformance `
            tests\unit\test_postgres_storage.py `
            -q

        if ($LASTEXITCODE -ne 0) {
            throw "PostgreSQL conformance failed with exit code $LASTEXITCODE"
        }

        $Passed.Add("PostgreSQL conformance")
    }
    else {
        Write-Warning "PostgreSQL conformance skipped: PLUGPULL_TEST_POSTGRES_DSN is unset."
        $Skipped.Add("PostgreSQL conformance")
    }

    # ---------------------------------------------------------
    # PostgreSQL multi-process and network-fault integration
    # ---------------------------------------------------------

    if ($env:PLUGPULL_TEST_POSTGRES_DSN -and $env:PLUGPULL_ORACLE_URL) {
        Write-Host "`n===== PostgreSQL runtime integration =====" -ForegroundColor Cyan

        $HealthUrl = $env:PLUGPULL_ORACLE_URL.TrimEnd("/") + "/health"

        try {
            Invoke-RestMethod -Uri $HealthUrl -TimeoutSec 5 | Out-Null
        }
        catch {
            throw "Effect Oracle is not healthy at $HealthUrl. Start it before running PostgreSQL runtime integration. $($_.Exception.Message)"
        }

        & $Python -m pytest `
            tests\integration\test_postgres_multi_instance_v9.py `
            tests\integration\test_postgres_network_faults_v10_integration.py `
            -q

        if ($LASTEXITCODE -ne 0) {
            throw "PostgreSQL runtime integration failed with exit code $LASTEXITCODE"
        }

        $Passed.Add("PostgreSQL runtime integration")
    }
    else {
        Write-Warning "PostgreSQL runtime integration skipped: PLUGPULL_TEST_POSTGRES_DSN and PLUGPULL_ORACLE_URL are both required."
        $Skipped.Add("PostgreSQL runtime integration")
    }

    # ---------------------------------------------------------
    # Package build and metadata validation
    # ---------------------------------------------------------

    $BuildModule = & $Python -c "import importlib.util; print('yes' if importlib.util.find_spec('build') else 'no')"
    $TwineModule = & $Python -c "import importlib.util; print('yes' if importlib.util.find_spec('twine') else 'no')"

    if ($LASTEXITCODE -ne 0) {
        throw "Unable to inspect package validation dependencies."
    }

    if ($BuildModule.Trim() -eq "yes" -and $TwineModule.Trim() -eq "yes") {
        Write-Host "`n===== Package build =====" -ForegroundColor Cyan

        & $Python -m build

        if ($LASTEXITCODE -ne 0) {
            throw "Package build failed with exit code $LASTEXITCODE"
        }

        Write-Host "`n===== Package metadata validation =====" -ForegroundColor Cyan

        & $Python -m twine check dist/*

        if ($LASTEXITCODE -ne 0) {
            throw "Twine validation failed with exit code $LASTEXITCODE"
        }

        $Passed.Add("Package build and metadata validation")
    }
    else {
        Write-Warning "Package validation skipped: install build and twine to enable it."
        $Skipped.Add("Package validation")
    }

    # ---------------------------------------------------------
    # Dependency vulnerability audit
    # ---------------------------------------------------------

    $AuditModule = & $Python -c "import importlib.util; print('yes' if importlib.util.find_spec('pip_audit') else 'no')"

    if ($LASTEXITCODE -ne 0) {
        throw "Unable to inspect dependency audit availability."
    }

    if ($AuditModule.Trim() -eq "yes") {
        Write-Host "`n===== Dependency audit =====" -ForegroundColor Cyan

        & $Python -m pip_audit --local

        if ($LASTEXITCODE -ne 0) {
            throw "Dependency audit failed with exit code $LASTEXITCODE"
        }

        $Passed.Add("Dependency audit")
    }
    else {
        Write-Warning "Dependency audit skipped: install pip-audit to enable it."
        $Skipped.Add("Dependency audit")
    }

    # ---------------------------------------------------------
    # Final verification summary
    # ---------------------------------------------------------

    Write-Host "`n========== RELEASE VERIFICATION SUMMARY ==========" -ForegroundColor Cyan

    foreach ($Item in $Passed) {
        Write-Host "[PASS] $Item" -ForegroundColor Green
    }

    foreach ($Item in $Skipped) {
        Write-Host "[SKIP] $Item" -ForegroundColor Yellow
    }

    Write-Host "`nPassed: $($Passed.Count)"
    Write-Host "Skipped: $($Skipped.Count)"

    if ($Skipped.Count -gt 0) {
        Write-Warning "Local verification completed with skipped checks. This is not a complete production qualification."
    }
    else {
        Write-Host "All configured local release checks passed." -ForegroundColor Green
    }
}
finally {
    Pop-Location
}
