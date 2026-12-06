# Phase 4 pre-run budget (plan 8.2): static-model flags on every training portion of the benchmark set,
# and the static hold-out baselines that are still missing. GPU. -> runs\phase4\budget.md, log runs\logs\phase4-budget.log
param([string]$Set = "extended")
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\phase4-budget.log"
Set-Content -Path $log -Value "phase4-budget $(Get-Date -Format s) set=$Set" -Encoding UTF8
$py = Join-Path $repo ".venv\Scripts\python.exe"
$env:PYTHONUNBUFFERED = "1"; $env:HF_HUB_DISABLE_PROGRESS_BARS = "1"
& $py -m calm_bench budget --set $Set 2>&1 | ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
