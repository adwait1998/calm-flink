# Stops only processes Phase 1 started; writes runs\logs\stop-phase1.log.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\stop-phase1.log"
Set-Content -Path $log -Value "stop-phase1 $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }

$targets = Get-CimInstance Win32_Process | Where-Object { $_.ProcessId -ne $PID } | Where-Object {
    ($_.Name -eq "powershell.exe" -and $_.CommandLine -match "\\phase1\.ps1") -or
    ($_.Name -eq "python.exe" -and $_.CommandLine -match "calm_model_server|calm_bench (replay|pipeline-auc)") -or
    ($_.Name -match "^docker(-compose)?\.exe$" -and $_.CommandLine -match "calm-job\.jar")
}
foreach ($p in $targets) {
    Log "stopping $($p.ProcessId) $($p.Name) :: $($p.CommandLine)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}
if (-not $targets) { Log "nothing to stop" }
# Cancel the run's Flink job too (dev cluster: every running job belongs to a Phase 1 run)
try {
    (Invoke-RestMethod "http://localhost:8081/jobs" -TimeoutSec 5).jobs | Where-Object { $_.status -in @("RUNNING", "RESTARTING", "CREATED") } |
        ForEach-Object { Log "cancelling flink job $($_.id)"; Invoke-RestMethod -Method Patch "http://localhost:8081/jobs/$($_.id)?mode=cancel" | Out-Null }
} catch { Log "flink not reachable: $_" }
foreach ($f in Get-ChildItem (Join-Path $repo "runs\logs") -Filter "phase1*-status.txt") {
    if ((Get-Content $f.FullName -Raw) -match "^\W*RUNNING") {
        Set-Content -Path $f.FullName -Value "STOPPED by stop-phase1 $(Get-Date -Format s)" -Encoding UTF8
        Log "marked $($f.Name) stopped"
    }
}

$os = Get-CimInstance Win32_OperatingSystem
Log ("ram total_gb={0:N1} free_gb={1:N1}" -f ($os.TotalVisibleMemorySize/1MB), ($os.FreePhysicalMemory/1MB))
Log "=== top memory users"
Get-Process | Sort-Object WorkingSet64 -Descending | Select-Object -First 12 |
    ForEach-Object { Log ("  {0,-28} {1,8:N0} MB" -f $_.ProcessName, ($_.WorkingSet64/1MB)) }
Log "=== wsl -l -v"
wsl.exe -l -v 2>&1 | ForEach-Object { Log ("  " + ("$_" -replace "`0", "")) }
$ddLogs = Join-Path $env:LOCALAPPDATA "Docker\log\host"
foreach ($f in @("com.docker.backend.exe.log", "Docker Desktop.exe.log")) {
    $p = Join-Path $ddLogs $f
    if (Test-Path $p) {
        Log "=== $f (errors and last lines)"
        Get-Content $p -Tail 400 | Where-Object { $_ -match "(?i)error|fatal|panic|oom|memory|wsl|exit" } |
            Select-Object -Last 40 | ForEach-Object { Log ("  " + $_) }
    } else { Log "=== $f not found under $ddLogs" }
}
Log "done"
