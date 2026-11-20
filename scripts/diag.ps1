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
        $names = @{}
        (Invoke-RestMethod "http://localhost:8081/jobs/$j").vertices | ForEach-Object { $names[$_.id] = $_.name.Substring(0, [math]::Min(50, $_.name.Length)) }
        $cfg = Invoke-RestMethod "http://localhost:8081/jobs/$j/checkpoints/config"
        "  checkpoint config: mode=$($cfg.mode) unaligned=$($cfg.unaligned_checkpoints) timeout=$($cfg.timeout) tolerable=$($cfg.tolerable_failed_checkpoints)"
        foreach ($h in ($cp.history | Select-Object -First 3)) {
            "  checkpoint $($h.id) $($h.status) unaligned=$($h.is_unaligned) acked=$($h.num_acknowledged_subtasks)/$($h.num_subtasks) age_ms=$([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - $h.trigger_timestamp)"
            $d = Invoke-RestMethod "http://localhost:8081/jobs/$j/checkpoints/details/$($h.id)"
            foreach ($t in $d.tasks.PSObject.Properties) {
                $v = $t.Value
                "    $($names[$t.Name]): acked $($v.num_acknowledged_subtasks)/$($v.num_subtasks) state=$($v.state_size) processed=$($v.processed_data) persisted=$($v.persisted_data)"
            }
        }
        (Invoke-RestMethod "http://localhost:8081/jobs/$j").vertices | ForEach-Object {
            $bp = Invoke-RestMethod "http://localhost:8081/jobs/$j/vertices/$($_.id)/backpressure"
            "  backpressure $($_.name.Substring(0, [math]::Min(40, $_.name.Length))): $($bp.backpressureLevel) busy=$($bp.subtasks[0].busyRatio) bp=$($bp.subtasks[0].backPressuredRatio)"
        }
        $ex = Invoke-RestMethod "http://localhost:8081/jobs/$j/exceptions?maxExceptions=5"
        foreach ($e in $ex.exceptionHistory.entries) {
            "  exception @$($e.timestamp) $($e.taskName):"
            ($e.stacktrace -split "`n" | Select-Object -First 25) | ForEach-Object { "    $_" }
        }
        (Invoke-RestMethod "http://localhost:8081/jobs/$j").vertices | ForEach-Object { "  vertex $($_.name.Substring(0, [math]::Min(60, $_.name.Length))): $($_.status)" }
    }
}
Section "judge" {
    (Invoke-WebRequest -UseBasicParsing http://localhost:8001/metrics -TimeoutSec 5).Content -split "`n" |
        Where-Object { $_ -match "^calm_judge_(requests_total|llm_calls_total|usd_total|parse_failures_total|tokens_total)" }
    $st = Get-ChildItem (Join-Path $repo "runs\logs") -Filter "phase*-status.txt" | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    $run = if ((Get-Content $st.FullName -Raw) -match "run=(\S+)") { $Matches[1] } else { $null }
    if (-not $run) {
        $l = Get-ChildItem (Join-Path $repo "runs\logs") -Filter "phase*-latest.log" | Sort-Object LastWriteTime -Descending | Select-Object -First 1
        if ((Get-Content $l.FullName -Raw) -match "run id: (\S+)") { $run = $Matches[1] }
    }
    if ($run) { "run $run -> " + (Invoke-WebRequest -UseBasicParsing "http://localhost:8001/runs/$run" -TimeoutSec 5).Content }
}
Section "judge log (tail)" { docker compose logs --no-color --tail 15 judge }
Section "warehouse" { docker compose exec -T taskmanager bash -c "ls -la /warehouse/calm/scores/metadata | tail -5; ls /warehouse/calm/verdicts/metadata 2>/dev/null | tail -3" }
Section "taskmanager errors" { docker compose logs --no-color --tail 2000 taskmanager | Select-String -Pattern "ERROR|Exception|Caused by" | Select-Object -Last 40 }
Section "compose ps" { docker compose ps --format "{{.Name}} {{.State}} {{.Status}}" }
Section "processes" {
    Get-CimInstance Win32_Process | Where-Object { $_.Name -match "^(powershell|python|docker)" } |
        ForEach-Object { "$($_.ProcessId) $($_.Name) :: $($_.CommandLine)" }
}
Section "jobmanager log (tail)" { docker compose logs --no-color --tail 40 jobmanager }
Section "taskmanager log (tail)" { docker compose logs --no-color --tail 40 taskmanager }
Log "done"
