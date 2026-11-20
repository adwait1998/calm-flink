# Re-score a finished pipeline run from what is still in Kafka (topics keep 1 day).
# Default: the run recorded in runs\logs\phase1-tmkill-status.txt. Launched by rescore.cmd.
param(
    [string]$RunId = "",
    [string]$FromStatus = "phase1-tmkill",
    [string]$Set = "WSD_94,101-freeway-traffic,9_3_500000_74.test_col_3",
    [switch]$CheckLate
)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$logDir = Join-Path $repo "runs\logs"
$log = Join-Path $logDir "rescore-latest.log"
$status = Join-Path $logDir "rescore-status.txt"
Set-Content -Path $log -Value "" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { $l = "[$(Get-Date -Format HH:mm:ss)] $m"; Write-Host $l; Add-Content -Path $log -Value $l -Encoding UTF8 }
if (-not $RunId) {
    $sf = Join-Path $logDir "$FromStatus-status.txt"
    $txt = Get-Content $sf -Raw -ErrorAction SilentlyContinue
    if ($txt -match "run=(\S+)") { $RunId = $Matches[1] }
}
if (-not $RunId) { Log "no run id (pass -RunId or finish a run first)"; Set-Content -Path $status -Value "FAILED no-run-id" -Encoding UTF8; exit 2 }
$py = Join-Path $repo ".venv\Scripts\python.exe"
$argv = @("-m", "calm_bench", "pipeline-auc", "--set", $Set, "--run-id", $RunId)
if ($CheckLate) { $argv += "--check-late" }
Log ("> " + $py + " " + ($argv -join " "))
& $py @argv 2>&1 | ForEach-Object { $s = "$_"; Write-Host $s; Add-Content -Path $log -Value $s -Encoding UTF8 }
$rc = $LASTEXITCODE
Log "pipeline-auc exit code: $rc"
Set-Content -Path $status -Value "DONE rc=$rc run=$RunId $(Get-Date -Format s)" -Encoding UTF8
exit $rc
