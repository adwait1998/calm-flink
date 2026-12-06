# Cap Docker Desktop's Linux VM (WSL 2) so it leaves memory for the model server and the fine-tune
# worker, and keep its swap file off the small C: drive. Writes %USERPROFILE%\.wslconfig (an existing
# one is kept as .wslconfig.bak), quits Docker Desktop and shuts WSL down; the next Docker start (for
# example by phase1.ps1) uses the new limits. No admin rights needed. Log: runs\logs\wsl-limit.log
param([string]$Memory = "6GB", [string]$Swap = "4GB", [string]$SwapFile = "E:\DevCache\wsl\swap.vhdx")
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\wsl-limit.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value "[$(Get-Date -Format HH:mm:ss)] $s" -Encoding UTF8 }
Set-Content -Path $log -Value "wsl-limit $(Get-Date -Format s)" -Encoding UTF8
Out-Log ("C: free {0:N1} GB" -f ((Get-PSDrive -Name C).Free / 1GB))
Get-ChildItem -Path $env:TEMP -Filter "*.vhdx" -Recurse -Force -ErrorAction SilentlyContinue |
    ForEach-Object { Out-Log ("vhdx in TEMP: {0} ({1:N2} GB)" -f $_.FullName, ($_.Length / 1GB)) }
$cfg = Join-Path $env:USERPROFILE ".wslconfig"
if (Test-Path $cfg) {
    Copy-Item $cfg "$cfg.bak" -Force
    Out-Log "existing .wslconfig kept as .wslconfig.bak:"
    Get-Content $cfg | ForEach-Object { Out-Log "  $_" }
}
New-Item -ItemType Directory -Force -Path (Split-Path $SwapFile) | Out-Null
$swapEsc = $SwapFile.Replace("\", "\\")
$text = @"
# Written by calm-flink scripts\wsl-limit.ps1: cap Docker's Linux VM so it leaves memory for the
# model server and the fine-tune worker, and keep its swap file off the small C: drive.
[wsl2]
memory=$Memory
swap=$Swap
swapFile=$swapEsc

[experimental]
autoMemoryReclaim=dropcache
"@
Set-Content -Path $cfg -Value $text -Encoding ASCII
Out-Log "wrote ${cfg}:"
Get-Content $cfg | ForEach-Object { Out-Log "  $_" }
Get-Process -Name "Docker Desktop" -ErrorAction SilentlyContinue |
    ForEach-Object { Out-Log "quitting Docker Desktop (pid $($_.Id))"; Stop-Process -Id $_.Id -Force }
Start-Sleep -Seconds 5
& wsl.exe --shutdown 2>&1 | ForEach-Object { Out-Log "  wsl: $_" }
Out-Log "wsl --shutdown exit code $LASTEXITCODE"
Start-Sleep -Seconds 5
Get-ChildItem -Path $env:TEMP -Filter "*.vhdx" -Recurse -Force -ErrorAction SilentlyContinue |
    ForEach-Object { Out-Log ("vhdx left in TEMP: {0} ({1:N2} GB)" -f $_.FullName, ($_.Length / 1GB)) }
Out-Log ("C: free {0:N1} GB" -f ((Get-PSDrive -Name C).Free / 1GB))
Out-Log "done"
