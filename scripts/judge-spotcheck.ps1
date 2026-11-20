# Plots of sampled verdicts for the Phase 2 hand check. Launched by judge-spotcheck.cmd.
param([string]$RunId = "", [string]$FromStatus = "phase2-run1", [int]$N = 20, [int]$Seed = 7)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\judge-spotcheck.log"
if (-not $RunId) {
    $txt = Get-Content (Join-Path $repo "runs\logs\$FromStatus-status.txt") -Raw -ErrorAction SilentlyContinue
    if ($txt -match "run=(\S+)") { $RunId = $Matches[1] }
}
Set-Content -Path $log -Value "judge-spotcheck $(Get-Date -Format s) run=$RunId" -Encoding UTF8
& docker compose --profile tools build scorer 2>&1 | Out-Null
& docker compose run --rm scorer judge-spotcheck --run-id $RunId --n $N --seed $Seed 2>&1 |
    ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
