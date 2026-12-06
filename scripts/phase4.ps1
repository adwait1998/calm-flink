# Phase 4 (docs/IMPLEMENTATION_PLAN.md section 8): the benchmark. Every series of the set gets one
# Phase 3 run (scripts\phase1.ps1 -Finetune) at full replay speed, smallest first, each with its
# own run id and its own $5 judge cap, all of them under -CapUsd. Resumes where it stopped: a
# series with an ok result.json is skipped. Keeps Windows awake while it runs. Launched by phase4.cmd.
# Log: runs\logs\phase4-latest.log. Per run: runs\phase4\<run id>\ (result.json, reports, logs).
param(
    [string]$Set = "extended",
    [string]$Only = "",               # comma-separated series instead of the set (dry run)
    [double]$CapUsd = 25,             # total judge spend of all Phase 4 runs
    [int]$MaxFailuresInARow = 2,
    [double]$MinFreeC = 5             # each run refuses to start with less free space on C: (GB)
)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$logDir = Join-Path $repo "runs\logs"
$p4Dir = Join-Path $repo "runs\phase4"
New-Item -ItemType Directory -Force -Path $logDir, $p4Dir | Out-Null
$log = Join-Path $logDir "phase4-latest.log"
$status = Join-Path $logDir "phase4-status.txt"
$py = Join-Path $repo ".venv\Scripts\python.exe"
$env:PYTHONUNBUFFERED = "1"
function Log([string]$msg) {
    $line = "[$(Get-Date -Format 'MM-dd HH:mm:ss')] $msg"
    Write-Host $line
    Add-Content -Path $log -Value $line -Encoding UTF8
}
function Free-C { [math]::Round((Get-PSDrive -Name C).Free / 1GB, 1) }
# Windows PowerShell drops empty arguments to native programs, so --only goes in only when set.
$sel = @("--set", $Set, "--cap-usd", "$CapUsd")
if ($Only) { $sel += @("--only", $Only) }
function Bench([string[]]$argv) { (& $py -m calm_bench @argv | Out-String).Trim() }

Add-Content -Path $log -Value "" -Encoding UTF8
$others = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.ProcessId -ne $PID -and $_.CommandLine -match "phase4\.ps1" })
if ($others.Count -gt 0) { Log "the benchmark is already running (pid $($others[0].ProcessId)): not starting a second one"; exit 2 }
Log "phase 4 start: set $Set$(if ($Only) { " (only $Only)" }), judge cap `$$CapUsd, C: free $(Free-C) GB"
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
Log "model files of stopped runs deleted: $(Bench @('phase4-clean'))"

# Keep Windows from sleeping while this runs (cleared when this process ends). Closing the lid can
# still put the laptop to sleep, and it must stay plugged in.
Add-Type -Namespace CalmPower -Name Native -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
$awake = [uint32]2147483649    # ES_CONTINUOUS (0x80000000) | ES_SYSTEM_REQUIRED (0x1)
function Stay-Awake { [void][CalmPower.Native]::SetThreadExecutionState($awake) }
Stay-Awake

$first = $true
$failsInARow = 0
$since = Get-Date -Format s          # failures before this launch do not count towards a series' attempts
while ($true) {
    $nxText = Bench (@("phase4-next", "--since", $since) + $sel)
    try { $nx = $nxText | ConvertFrom-Json } catch { Log "phase4-next failed: $nxText"; break }
    if (-not $nx.series) { Log "stopping: $($nx.reason) ($($nx.done)/$($nx.total) done, `$$([math]::Round($nx.spent_usd, 2)) spent)"; break }
    $runId = "p4-" + (Get-Date -Format "yyyyMMdd-HHmmss")
    Log ("$($nx.series): run $runId, attempt $($nx.attempt); $($nx.done)/$($nx.total) done, " +
         "`$$([math]::Round($nx.spent_usd, 2)) spent, ~`$$([math]::Round($nx.est_usd, 2)) for this one; C: free $(Free-C) GB")
    Set-Content -Path $status -Value "RUNNING $($nx.series) $runId $(Get-Date -Format s)" -Encoding UTF8
    $argv = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$PSScriptRoot\phase1.ps1`"",
              "-Finetune", "-Set", $nx.series, "-RunId", $runId, "-Speed", "0", "-PhaseDir", "phase4",
              "-KeepModelFiles", "1", "-WaitTimeout", "$($nx.wait_timeout)", "-JudgeTimeout", "$($nx.judge_timeout)",
              "-LogName", "phase4-run", "-MinFreeC", "$MinFreeC", "-FinetuneAfterStream",
              "-ExpectScored", "$($nx.expect_scored)")
    if (-not $first) { $argv += @("-SkipBuild", "-SkipGolden") }   # built and checked by the first run
    $started = Get-Date -Format s
    $p = Start-Process -FilePath "powershell.exe" -ArgumentList $argv -PassThru -NoNewWindow
    $null = $p.Handle                      # without this, Windows PowerShell loses the exit code
    while (-not $p.WaitForExit(60000)) { Stay-Awake }
    $rc = $p.ExitCode
    $finished = Get-Date -Format s
    $first = $false
    $runDir = Join-Path $p4Dir $runId
    New-Item -ItemType Directory -Force -Path $runDir | Out-Null
    foreach ($f in @(@("phase4-run-latest.log", "run.log"), @("finetune-worker.err.log", "finetune-worker.log"),
                     @("model-server.err.log", "model-server.log"))) {
        Copy-Item (Join-Path $logDir $f[0]) (Join-Path $runDir $f[1]) -ErrorAction SilentlyContinue
    }
    # logs of a worker restarted by the run (finetune-worker-r1.err.log, ...), this run's only
    Get-ChildItem $logDir -Filter "finetune-worker-r*.err.log" -ErrorAction SilentlyContinue |
        Where-Object { $_.LastWriteTime -ge [datetime]$started } |
        ForEach-Object { Copy-Item $_.FullName (Join-Path $runDir ($_.Name -replace '\.err\.log$', '.log')) }
    $resText = Bench @("phase4-result", "--run-id", $runId, "--series", $nx.series, "--rc", "$rc",
                       "--started", $started, "--finished", $finished, "--prune-models")
    $res = $null
    try { $res = $resText | ConvertFrom-Json } catch { Log "phase4-result failed: $resText" }
    if ($res) {
        Log ("  $($res.status) (rc $rc) in $([math]::Round($res.wall_s / 60)) min: AUC $($res.orig_auc) -> $($res.tuned_auc) " +
             "($($res.final_version), $($res.batches) batches), judge `$$($res.judge_usd), $($res.pruned_files) model files deleted")
    }
    $null = Bench (@("phase4-status") + $sel)
    $runStatus = "$(Get-Content (Join-Path $logDir 'phase4-run-status.txt') -Raw -ErrorAction SilentlyContinue)".Trim()
    if ($runStatus -match "c-drive-low") { Log "stopping: C: is low on space ($(Free-C) GB free)"; break }
    if ($res -and $res.status -eq "ok") { $failsInARow = 0 } else {
        $failsInARow++
        Log "  run status: $runStatus"
        if ($failsInARow -ge $MaxFailuresInARow) { Log "stopping: $failsInARow failures in a row"; break }
    }
}
$null = Bench (@("phase4-status") + $sel)
Log "progress table: runs\phase4\progress.md; C: free $(Free-C) GB"
Set-Content -Path $status -Value "DONE $(Get-Date -Format s)" -Encoding UTF8
