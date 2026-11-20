# Read-only: the judge's spend per run and per model, from its cache -> runs\logs\judge-spend.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\judge-spend.log"
Set-Content -Path $log -Value "judge-spend $(Get-Date -Format s)" -Encoding UTF8
Get-Content (Join-Path $PSScriptRoot "judge-spend.py") -Raw | & docker compose exec -T judge python - 2>&1 | ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
