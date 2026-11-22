# Read-only: the current input watermark of every vertex of the running Flink jobs -> runs\logs\flink-watermarks.log
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\flink-watermarks.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
Set-Content -Path $log -Value "flink-watermarks $(Get-Date -Format s)" -Encoding UTF8
try {
    $jobs = (Invoke-RestMethod "http://localhost:8081/jobs" -TimeoutSec 5).jobs | Where-Object { $_.status -eq "RUNNING" }
    foreach ($j in $jobs) {
        $d = Invoke-RestMethod "http://localhost:8081/jobs/$($j.id)" -TimeoutSec 5
        Out-Log "job $($j.id) $($d.name)"
        foreach ($v in $d.vertices) {
            $wm = (Invoke-RestMethod "http://localhost:8081/jobs/$($j.id)/vertices/$($v.id)/watermarks" -TimeoutSec 5) |
                ForEach-Object { "$($_.id)=$($_.value)" }
            $m = Invoke-RestMethod "http://localhost:8081/jobs/$($j.id)/vertices/$($v.id)/subtasks/metrics?get=numRecordsIn,numRecordsOut" -TimeoutSec 5 |
                ForEach-Object { "$($_.id)=$($_.sum)" }
            Out-Log ("  " + $v.name.Substring(0, [Math]::Min(70, $v.name.Length)) + " | " + ($wm -join " ") + " | " + ($m -join " "))
            # operator-level metrics inside the chain: watermarks and the pipeline's own counters
            $ids = (Invoke-RestMethod "http://localhost:8081/jobs/$($j.id)/vertices/$($v.id)/metrics" -TimeoutSec 5).id |
                Where-Object { $_ -match "Watermark|points_scored|forecast_|judge_|finetune_|anomalies|windows_emitted|model_versions|numRecordsInPerSecond" -and $_ -notmatch "PerSecond" }
            foreach ($id in $ids) {
                try {
                    $x = Invoke-RestMethod ("http://localhost:8081/jobs/$($j.id)/vertices/$($v.id)/metrics?get=" + [uri]::EscapeDataString($id)) -TimeoutSec 5
                    Out-Log ("      " + $id + " = " + $x[0].value)
                } catch { Out-Log ("      " + $id + " : " + $_) }
            }
        }
    }
} catch { Out-Log "error: $_" }
Out-Log "done"
