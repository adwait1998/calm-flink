# Re-run the Phase 2 judge report (read-only) for the last run 1 and run 2 -> runs\logs\judge-report.log
param([string[]]$RunIds = @(), [string[]]$FromStatus = @("phase2-run1", "phase2-run2"))
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\judge-report.log"
if (-not $RunIds) {
    $RunIds = foreach ($s in $FromStatus) {
        $txt = Get-Content (Join-Path $repo "runs\logs\$s-status.txt") -Raw -ErrorAction SilentlyContinue
        if ($txt -match "run=(\S+)") { $Matches[1] }
    }
}
Set-Content -Path $log -Value "judge-report $(Get-Date -Format s) runs=$($RunIds -join ',')" -Encoding UTF8
& docker compose --profile tools build scorer 2>&1 | Out-Null
$rc = 0
foreach ($r in $RunIds) {
    & docker compose run --rm scorer judge-report --run-id $r --timeout 120 2>&1 |
        ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
    Add-Content -Path $log -Value "run $r rc=$LASTEXITCODE" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { $rc = $LASTEXITCODE }
}
Add-Content -Path $log -Value "done rc=$rc" -Encoding UTF8
