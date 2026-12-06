# Move Windows' crash dumps of python.exe (the fine-tune worker dying out of memory, 0.65 GB each)
# from C: to E:\DevCache\crashdumps. Moves only, deletes nothing. Log: runs\logs\move-crashdumps.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\move-crashdumps.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value "[$(Get-Date -Format HH:mm:ss)] $s" -Encoding UTF8 }
Set-Content -Path $log -Value "move-crashdumps $(Get-Date -Format s)" -Encoding UTF8
$src = Join-Path $env:LOCALAPPDATA "CrashDumps"
$dst = "E:\DevCache\crashdumps"
New-Item -ItemType Directory -Force -Path $dst | Out-Null
Out-Log ("C: free {0:N1} GB" -f ((Get-PSDrive -Name C).Free / 1GB))
Get-ChildItem -LiteralPath $src -Filter "python.exe.*.dmp" -File -ErrorAction SilentlyContinue | ForEach-Object {
    try {
        Move-Item -LiteralPath $_.FullName -Destination (Join-Path $dst $_.Name) -ErrorAction Stop
        Out-Log ("moved {0} ({1:N2} GB)" -f $_.Name, ($_.Length / 1GB))
    } catch { Out-Log "could not move $($_.Name): $_" }
}
Out-Log ("C: free {0:N1} GB" -f ((Get-PSDrive -Name C).Free / 1GB))
Out-Log "done"
