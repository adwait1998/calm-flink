# Phase 4 report: RESULTS.md and two figures from runs\phase4\*\result.json, made in the scorer
# container (it has matplotlib), then copied to the repo root and docs\. Log: runs\logs\phase4-report.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\phase4-report.log"
Set-Content -Path $log -Value "phase4-report $(Get-Date -Format s)" -Encoding UTF8
& docker compose --profile tools run --rm scorer phase4-report @args 2>&1 |
    ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
$rc = $LASTEXITCODE
$src = Join-Path $repo "runs\phase4\report"
if ($rc -eq 0 -and (Test-Path (Join-Path $src "RESULTS.md"))) {
    Copy-Item (Join-Path $src "RESULTS.md") (Join-Path $repo "RESULTS.md") -Force
    foreach ($f in @("fig5_ours.png", "phase4-delta.png")) {
        Copy-Item (Join-Path $src $f) (Join-Path $repo "docs\$f") -Force -ErrorAction SilentlyContinue
    }
    Add-Content -Path $log -Value "copied RESULTS.md to the repo root and the figures to docs\" -Encoding UTF8
}
Add-Content -Path $log -Value "done rc=$rc" -Encoding UTF8
