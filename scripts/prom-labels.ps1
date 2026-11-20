# Read-only: which label values Prometheus holds for the metrics the Grafana dashboard uses
# (last 24 h, so it works after a run has finished). Writes runs\logs\prom-labels.log.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\prom-labels.log"
Set-Content -Path $log -Value "prom-labels $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }
$metrics = @(
    "flink_taskmanager_job_task_operator_numRecordsOut",
    "flink_taskmanager_job_task_operator_numRecordsIn",
    "flink_taskmanager_job_task_operator_windows_emitted",
    "flink_taskmanager_job_task_operator_late_points",
    "flink_taskmanager_job_task_operator_points_scored",
    "flink_taskmanager_job_task_operator_forecast_requests",
    "flink_taskmanager_job_task_operator_pendingRecords",
    "flink_taskmanager_job_task_operator_KafkaSourceReader_KafkaConsumer_records_lag_max",
    "flink_taskmanager_job_task_operator_currentOutputWatermark",
    "flink_taskmanager_job_task_busyTimeMsPerSecond",
    "flink_taskmanager_job_task_backPressuredTimeMsPerSecond",
    "flink_jobmanager_job_lastCheckpointDuration",
    "flink_jobmanager_job_numRestarts",
    "calm_forecast_request_seconds_bucket",
    "calm_forecast_batch_size_bucket",
    "calm_forecast_requests_total"
)
$end = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$start = $end - 86400
foreach ($m in $metrics) {
    try {
        $r = Invoke-RestMethod "http://localhost:9090/api/v1/series?match[]=$m&start=$start&end=$end"
        $sets = $r.data | ForEach-Object {
            $o = $_; ($o.PSObject.Properties | Where-Object { $_.Name -notin @("__name__", "instance", "host", "tm_id", "job_id", "task_attempt_id", "subtask_index", "task_attempt_num", "task_id") } |
                ForEach-Object { "$($_.Name)=$($_.Value)" }) -join " | " } | Sort-Object -Unique
        Log "=== $m  ($($r.data.Count) series)"
        $sets | ForEach-Object { Log "  $_" }
    } catch { Log "=== $m  ERROR $_" }
}
Log "done"
