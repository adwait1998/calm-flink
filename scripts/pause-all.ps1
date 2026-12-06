# Stop everything the launchers started: run scripts, replay, fine-tune worker, model server,
# Flink jobs, then the containers (volumes are kept). -> runs\logs\pause-all.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$log = Join-Path $repo "runs\logs\pause-all.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value "[$(Get-Date -Format HH:mm:ss)] $s" -Encoding UTF8 }
Set-Content -Path $log -Value "pause-all $(Get-Date -Format s)" -Encoding UTF8
$me = $PID
# The benchmark loop first, or it would record the run stopped below as failed and start the next one
Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.ProcessId -ne $me -and $_.CommandLine -and $_.CommandLine -match "phase4\.ps1" } |
    ForEach-Object { Out-Log "stopping the benchmark loop, pid $($_.ProcessId)"; Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.ProcessId -ne $me -and $_.CommandLine -and
                   ($_.CommandLine -match "phase1\.ps1|calm_bench replay|calm_finetune|calm_model_server") } |
    ForEach-Object {
        Out-Log "stopping pid $($_.ProcessId): $($_.CommandLine.Substring(0, [Math]::Min(160, $_.CommandLine.Length)))"
        Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
    }
try {
    (Invoke-RestMethod "http://localhost:8081/jobs" -TimeoutSec 5).jobs | Where-Object { $_.status -in @("RUNNING", "RESTARTING", "CREATED") } |
        ForEach-Object { Out-Log "cancelling Flink job $($_.id)"; Invoke-RestMethod -Method Patch "http://localhost:8081/jobs/$($_.id)?mode=cancel" | Out-Null }
} catch { Out-Log "Flink REST not reachable: $_" }
Start-Sleep -Seconds 3
foreach ($f in Get-ChildItem (Join-Path $repo "runs\logs") -Filter "*-status.txt") {
    $t = Get-Content $f.FullName -Raw -ErrorAction SilentlyContinue
    if ($t -match "^\W*RUNNING") { Set-Content -Path $f.FullName -Value "PAUSED $(Get-Date -Format s) (was: $($t.Trim()))" -Encoding UTF8; Out-Log "marked $($f.Name) PAUSED" }
}
& docker compose --profile judge --profile tools down 2>&1 | ForEach-Object { Out-Log "  $_" }
Out-Log "C: free $([math]::Round((Get-PSDrive -Name C).Free / 1GB, 1)) GB"
Out-Log "done"
