# Read-only diagnostics. Writes runs\logs\diag.log. Changes nothing.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$log = Join-Path $repo "runs\logs\diag.log"
Set-Content -Path $log -Value "diag $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }
function Section([string]$t, [scriptblock]$sb) {
    Log "=== $t"
    try { & $sb 2>&1 | ForEach-Object { Log ("  " + "$_") } } catch { Log "  ERROR: $_" }
}
Section "flink jobs" { (Invoke-RestMethod "http://localhost:8081/jobs/overview").jobs | ForEach-Object { "$($_.jid) $($_.name) $($_.state) start=$($_.'start-time')" } }
Section "flink taskmanagers" { (Invoke-RestMethod "http://localhost:8081/taskmanagers").taskmanagers | ForEach-Object { "$($_.id) slots=$($_.slotsNumber) free=$($_.freeSlots)" } }
Section "compose ps" { docker compose ps --format "{{.Name}} {{.State}} {{.Status}}" }
Section "processes" {
    Get-CimInstance Win32_Process | Where-Object { $_.Name -match "^(powershell|python|docker)" } |
        ForEach-Object { "$($_.ProcessId) $($_.Name) :: $($_.CommandLine)" }
}
Section "jobmanager log (tail)" { docker compose logs --no-color --tail 40 jobmanager }
Section "taskmanager log (tail)" { docker compose logs --no-color --tail 40 taskmanager }
Log "done"
