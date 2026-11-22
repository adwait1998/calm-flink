# Uninstall Ollama (per-user install on C:) and its leftovers. Models on E: are measured, not deleted.
# -> runs\logs\remove-ollama.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\remove-ollama.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
function Free-C { [math]::Round((Get-PSDrive -Name C).Free / 1GB, 1) }
Set-Content -Path $log -Value "remove-ollama $(Get-Date -Format s)" -Encoding UTF8
Out-Log "C: free before: $(Free-C) GB"
Get-Process -Name "ollama", "ollama app" -ErrorAction SilentlyContinue | ForEach-Object {
    Out-Log "stopping $($_.ProcessName) (pid $($_.Id))"; Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
Start-Sleep -Seconds 3
$dir = Join-Path $env:LOCALAPPDATA "Programs\Ollama"
$unins = Get-ChildItem -LiteralPath $dir -Filter "unins*.exe" -ErrorAction SilentlyContinue | Select-Object -First 1
if ($unins) {
    Out-Log "running $($unins.FullName) /VERYSILENT"
    $p = Start-Process -FilePath $unins.FullName -ArgumentList "/VERYSILENT", "/SUPPRESSMSGBOXES", "/NORESTART" -Wait -PassThru
    Out-Log "uninstaller exit code $($p.ExitCode)"
    $t0 = Get-Date
    while ((Test-Path -LiteralPath (Join-Path $dir "ollama.exe")) -and ((Get-Date) - $t0).TotalSeconds -lt 180) { Start-Sleep -Seconds 3 }
} else { Out-Log "no uninstaller in $dir" }
Start-Sleep -Seconds 3
foreach ($p in @($dir, (Join-Path $env:LOCALAPPDATA "Ollama"), (Join-Path $env:USERPROFILE ".ollama"))) {
    if (Test-Path -LiteralPath $p) {
        Remove-Item -LiteralPath $p -Recurse -Force -ErrorAction SilentlyContinue
        Out-Log ("removed leftover " + $p + $(if (Test-Path -LiteralPath $p) { " (partly: some files still in use)" } else { "" }))
    }
}
$m = [Environment]::GetEnvironmentVariable("OLLAMA_MODELS", "User")
if ($m) { [Environment]::SetEnvironmentVariable("OLLAMA_MODELS", $null, "User"); Out-Log "removed user variable OLLAMA_MODELS ($m)" }
$path = [Environment]::GetEnvironmentVariable("Path", "User")
$keep = ($path -split ";") | Where-Object { $_ -and ($_ -notmatch "\\Programs\\Ollama") }
if (($path -split ";").Count -ne $keep.Count) { [Environment]::SetEnvironmentVariable("Path", ($keep -join ";"), "User"); Out-Log "removed the Ollama folder from the user Path" }
if ($m -and (Test-Path -LiteralPath $m)) {
    $sum = (Get-ChildItem -LiteralPath $m -Recurse -Force -File -ErrorAction SilentlyContinue | Measure-Object -Property Length -Sum).Sum
    Out-Log ("models kept on E: at {0}: {1:N1} GB" -f $m, ($sum / 1GB))
}
$still = Get-Process -Name "ollama", "ollama app" -ErrorAction SilentlyContinue
Out-Log ("ollama processes still running: " + $(if ($still) { $still.Count } else { 0 }))
Out-Log "C: free after: $(Free-C) GB"
Out-Log "done"
