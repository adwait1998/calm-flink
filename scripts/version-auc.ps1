# Hold-out AUC of the base model and every fine-tuned version of the last Phase 3 run (GPU if free)
# -> runs\phase3\<run>\version-auc.md, log runs\logs\version-auc.log
param([string]$RunId = "")
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\version-auc.log"
if (-not $RunId) {
    $t = Get-Content (Join-Path $repo "runs\logs\phase3-run-latest.log") -Raw -ErrorAction SilentlyContinue
    if ($t -match "run id: (\S+)") { $RunId = $Matches[1] }
}
Set-Content -Path $log -Value "version-auc $(Get-Date -Format s) run=$RunId" -Encoding UTF8
$py = Join-Path $repo ".venv\Scripts\python.exe"
& $py -m calm_bench final-auc --run-id $RunId --set WSD_94 --all-versions 2>&1 | ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
