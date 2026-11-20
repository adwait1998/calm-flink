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
Section "flink job details" {
    (Invoke-RestMethod "http://localhost:8081/jobs/overview").jobs | Where-Object { $_.state -in @("RUNNING", "RESTARTING", "FAILING", "CREATED") } | ForEach-Object {
        $j = $_.jid
        $m = Invoke-RestMethod "http://localhost:8081/jobs/$j/metrics?get=numRestarts"
        $cp = Invoke-RestMethod "http://localhost:8081/jobs/$j/checkpoints"
        "$j $($_.state) restarts=$($m[0].value) checkpoints completed=$($cp.counts.completed) failed=$($cp.counts.failed) in_progress=$($cp.counts.in_progress)"
        if ($cp.latest.failed) { "  last failed checkpoint: $($cp.latest.failed.id) $($cp.latest.failed.failure_message)" }
        $ex = Invoke-RestMethod "http://localhost:8081/jobs/$j/exceptions?maxExceptions=5"
        foreach ($e in $ex.exceptionHistory.entries) {
            "  exception @$($e.timestamp) $($e.taskName):"
            ($e.stacktrace -split "`n" | Select-Object -First 25) | ForEach-Object { "    $_" }
        }
        (Invoke-RestMethod "http://localhost:8081/jobs/$j").vertices | ForEach-Object { "  vertex $($_.name.Substring(0, [math]::Min(60, $_.name.Length))): $($_.status)" }
    }
}
Section "warehouse" { docker compose exec -T taskmanager bash -c "ls -la /warehouse/calm/scores/metadata | tail -15; find /warehouse/calm/scores/data -type f | wc -l" }
Section "taskmanager errors" { docker compose logs --no-color --tail 2000 taskmanager | Select-String -Pattern "ERROR|Exception|Caused by" | Select-Object -Last 40 }
Section "compose ps" { docker compose ps --format "{{.Name}} {{.State}} {{.Status}}" }
Section "processes" {
    Get-CimInstance Win32_Process | Where-Object { $_.Name -match "^(powershell|python|docker)" } |
        ForEach-Object { "$($_.ProcessId) $($_.Name) :: $($_.CommandLine)" }
}
Section "jobmanager log (tail)" { docker compose logs --no-color --tail 40 jobmanager }
Section "taskmanager log (tail)" { docker compose logs --no-color --tail 40 taskmanager }
Log "done"
