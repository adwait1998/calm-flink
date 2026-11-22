$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\kick-eos.log"
$py = Join-Path $repo ".venv\Scripts\python.exe"
Set-Content -Path $log -Value "kick-eos $(Get-Date -Format s)" -Encoding UTF8
& $py (Join-Path $PSScriptRoot "kick_eos.py") 2>&1 | ForEach-Object { Add-Content -Path $log -Value "$_" -Encoding UTF8 }
Add-Content -Path $log -Value "done rc=$LASTEXITCODE" -Encoding UTF8
