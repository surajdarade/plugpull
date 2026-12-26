$ErrorActionPreference = "Stop"
$Python = ".\.venv\Scripts\python.exe"

& $Python -m pytest
if ($LASTEXITCODE -ne 0) { throw "pytest failed" }

& .\.venv\Scripts\ruff.exe check .
if ($LASTEXITCODE -ne 0) { throw "ruff failed" }

& .\.venv\Scripts\mypy.exe
if ($LASTEXITCODE -ne 0) { throw "mypy failed" }

& .\.venv\Scripts\lint-imports.exe
if ($LASTEXITCODE -ne 0) { throw "import-linter failed" }
