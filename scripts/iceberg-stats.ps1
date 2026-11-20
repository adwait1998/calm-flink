# Read-only: flagged points per series in calm.scores for the last Phase 1 run (judge workload).
param([string]$RunId = "", [string]$FromStatus = "phase1", [string]$Set = "WSD_94,101-freeway-traffic,9_3_500000_74.test_col_3")
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\iceberg-stats.log"
if (-not $RunId) {
    $txt = Get-Content (Join-Path $repo "runs\logs\$FromStatus-status.txt") -Raw -ErrorAction SilentlyContinue
    if ($txt -match "run=(\S+)") { $RunId = $Matches[1] }
}
Set-Content -Path $log -Value "iceberg-stats $(Get-Date -Format s) run=$RunId" -Encoding UTF8
& docker compose run --rm scorer iceberg-stats --set $Set --run-id $RunId 2>&1 | ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
