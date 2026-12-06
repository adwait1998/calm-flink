# Phase 1 end to end (see docs/IMPLEMENTATION_PLAN.md section 5). Launched by phase1.cmd.
# With -Judge it runs Phase 2 instead (section 6): the LLM judge on every flagged point.
# With -Finetune it runs Phase 3 (section 7): batches -> fine-tune worker -> model hot swap, then
# the final model is scored on the hold-out. -KillWorkerAt N kills the worker mid-training once.
# Steps: docker check -> build jar (Maven in Docker) -> compose up -> topics -> python deps
#        -> model server (native, GPU) -> submit Flink job -> replay -> score -> cancel job
param(
    [string]$Set = "WSD_94,101-freeway-traffic,9_3_500000_74.test_col_3",
    [string]$RunId = "",
    [double]$LateFraction = 0.0,
    [int]$MaxLateness = 10,
    [double]$Speed = 0,
    [int]$KillTaskManagerAt = 0,      # seconds after the replay starts; 0 = no kill
    [string]$LogName = "phase1",
    [switch]$DumpMetrics,
    [switch]$SkipBuild,
    [switch]$SkipTests,
    [switch]$KeepModelServer,
    [switch]$NoIceberg,              # skip the calm.scores Iceberg sink and its check
    [switch]$Judge,                  # Phase 2: LLM judge on flagged points (verdicts -> calm.verdicts)
    [string]$Portion = "all",        # all | train (first 80% of each series)
    [string]$JudgeLlm = "",          # override CALM_JUDGE_LLM: anthropic | heuristic (free dry run)
    [switch]$SkipGolden,             # skip the judge's golden cases
    [double]$MinFreeC = 5,           # refuse to start with less free space (GB) on C:
    [switch]$Finetune,               # Phase 3 (implies -Judge and -Portion train)
    [int]$BatchSize = 1024,          # N (D-26)
    [string]$WorkerDevice = "cpu",   # D-29
    [int]$KillWorkerAt = 0,          # seconds after the replay starts: kill the worker at its next training
    [string]$PhaseDir = "",          # output folder under runs\ (default phase3 with -Finetune, else phase2)
    [int]$KeepModelFiles = 0,        # worker keeps only the newest N model files per series (0 = all)
    [int]$WaitTimeout = 5400,        # seconds to wait for the last fine-tunes after the stream
    [int]$JudgeTimeout = 3600,       # seconds to wait for every verdict after the stream
    [switch]$FinetuneAfterStream,    # Phase 4 (D-33): start the worker once every verdict is in, with
                                     # the model server stopped, so the two never compete for memory
    [int]$ExpectScored = 0           # points the whole stream scores; the judge report waits for all of them
)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"   # caches and temp files on E:
$logDir = Join-Path $repo "runs\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir "$LogName-latest.log"
$status = Join-Path $logDir "$LogName-status.txt"
Set-Content -Path $log -Value "" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
if ($Finetune) { $Judge = [switch]$true; if ($Portion -eq "all") { $Portion = "train" } }
if (-not $RunId) { $RunId = $(if ($Finetune) { "p3-" } elseif ($Judge) { "p2-" } else { "p1-" }) + (Get-Date -Format "yyyyMMdd-HHmmss") }
$phaseDir = if ($PhaseDir) { $PhaseDir } elseif ($Finetune) { "phase3" } else { "phase2" }

function Log([string]$msg) {
    $line = "[$(Get-Date -Format HH:mm:ss)] $msg"
    Write-Host $line
    Add-Content -Path $log -Value $line -Encoding UTF8
}
function Run([string]$exe, [string[]]$argv) {
    Log ("> " + $exe + " " + ($argv -join " "))
    & $exe @argv 2>&1 | ForEach-Object {
        $s = "$_"
        Write-Host $s
        Add-Content -Path $log -Value $s -Encoding UTF8
    }
    return $LASTEXITCODE
}
function Capture([string]$exe, [string[]]$argv) {
    $out = & $exe @argv 2>&1 | ForEach-Object { "$_" }
    $out | ForEach-Object { Add-Content -Path $log -Value $_ -Encoding UTF8 }
    return ($out -join "`n")
}
function Fail([string]$step) {
    Log "FAILED: $step"
    Set-Content -Path $status -Value "FAILED $step $(Get-Date -Format s)" -Encoding UTF8
    if ($script:modelProc -and -not $KeepModelServer) { Stop-Process -Id $script:modelProc.Id -Force -ErrorAction SilentlyContinue }
    if ($script:workerProc) { Stop-Process -Id $script:workerProc.Id -Force -ErrorAction SilentlyContinue }
    exit 1
}
function Wait-Until([string]$what, [scriptblock]$cond, [int]$seconds) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        if (& $cond) { Log "${what}: ready"; return $true }
        Start-Sleep -Seconds 3
    }
    Log "${what}: not ready after ${seconds}s"
    return $false
}
function Http-Ok([string]$url) {
    try { $r = Invoke-WebRequest -UseBasicParsing -Uri $url -TimeoutSec 5; return $r.StatusCode -eq 200 } catch { return $false }
}

Log "run id: $RunId   set: $Set   portion: $Portion   late fraction: $LateFraction   judge: $Judge"
# Everything we write is on E:, but Windows grows its page file on C: under memory pressure.
function Free-C { [math]::Round((Get-PSDrive -Name C).Free / 1GB, 1) }
$cStart = Free-C
Log "C: free ${cStart} GB"
if ($cStart -lt $MinFreeC) { Log "C: has under $MinFreeC GB free: free space or move the page file first (scripts\disk-check.cmd)"; Fail "c-drive-low" }
if ($cStart -lt 10) { Log "warning: C: is under 10 GB free" }
$py = Join-Path $repo ".venv\Scripts\python.exe"
$uv = Join-Path $repo ".tools\Scripts\uv.exe"
if (-not (Test-Path $py)) { Fail "python-env-missing (run scripts\run-phase0.cmd once first)" }
$env:PYTHONUNBUFFERED = "1"; $env:PYTHONUTF8 = "1"; $env:HF_HUB_DISABLE_PROGRESS_BARS = "1"; $env:UV_NO_PROGRESS = "1"

# --- 1. Docker
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dd = "$env:ProgramFiles\Docker\Docker\resources\bin"
    if (Test-Path $dd) { $env:PATH = "$dd;" + $env:PATH } else { Fail "docker-not-installed" }
}
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    $exe = "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
    if (Test-Path $exe) { Log "starting Docker Desktop"; Start-Process $exe }
    if (-not (Wait-Until "docker engine" { docker info *> $null; $LASTEXITCODE -eq 0 } 240)) { Fail "docker-engine-not-running" }
}
Run "docker" @("version", "--format", "client {{.Client.Version}} / server {{.Server.Version}}") | Out-Null

# --- 2. Build the Flink job (Maven runs inside Docker; no JDK needed on Windows)
# Rebuild when the sources' content differs from what the jar was built from (a timestamp check
# missed an edit made while a build was running).
. "$PSScriptRoot\flink-hash.ps1"
$jar = Join-Path $repo "flink\target\calm-job.jar"
$hashFile = Join-Path $repo "flink\target\source.sha256"
$srcHash = Get-FlinkSourceHash $repo
$stale = -not (Test-Path $jar) -or -not (Test-Path $hashFile) -or ((Get-Content $hashFile -Raw).Trim() -ne $srcHash)
# -SkipBuild skips the image builds, never a stale jar: a fix to the job must reach the next run
# (Phase 4 passes -SkipBuild to every run after its first). Tests are skipped then, so run them
# before changing the job mid-benchmark.
if ($stale) {
    New-Item -ItemType Directory -Force -Path (Join-Path $repo ".m2") | Out-Null
    $goal = if ($SkipTests -or $SkipBuild) { @("-B", "-ntp", "-DskipTests", "package") } else { @("-B", "-ntp", "verify") }
    if ($SkipBuild) { Log "flink sources changed since the jar was built: rebuilding it (tests skipped)" }
    $rc = Run "docker" (@("run", "--rm", "-v", "${repo}\flink:/src", "-v", "${repo}\.m2:/root/.m2",
                          "-w", "/src", "maven:3.9-eclipse-temurin-17", "mvn") + $goal)
    if ($rc -ne 0 -or -not (Test-Path $jar)) { Fail "flink-build" }
    Set-Content -Path $hashFile -Value $srcHash -Encoding ASCII
}
Log ("jar: " + (Get-Item $jar).Length + " bytes")

# --- 3. Stack
$rc = Run "docker" @("compose", "up", "-d")
if ($rc -ne 0) { Fail "compose-up" }
if (-not (Wait-Until "redpanda" {
        $h = & docker compose exec -T redpanda rpk cluster health 2>$null | Out-String
        $h -match "Healthy:\s+true" } 180)) { Fail "redpanda-not-healthy" }
if (-not (Wait-Until "flink rest" { Http-Ok "http://localhost:8081/overview" } 120)) { Fail "flink-rest" }
# A fresh TaskManager per run: job classloaders leak metaspace across jobs (see docker-compose.yml).
Run "docker" @("compose", "restart", "taskmanager") | Out-Null
if (-not (Wait-Until "taskmanager registered" {
        try { (Invoke-RestMethod "http://localhost:8081/overview").taskmanagers -ge 1 -and
              (Invoke-RestMethod "http://localhost:8081/overview")."slots-available" -ge 1 } catch { $false } } 120)) { Fail "taskmanager" }

# --- 4. Topics (idempotent). Small segments + 1-day retention keep Redpanda's disk use low
#        (Docker's disk image may sit on a nearly full C: drive).
Capture "docker" @("compose", "exec", "-T", "redpanda", "rpk", "cluster", "config", "set", "log_segment_size", "16777216") | Out-Null
foreach ($t in @(@("ts.raw", 4), @("anomaly.scores", 4), @("ts.late", 1), @("forecast.failed", 1), @("run.control", 1),
                 @("judge.verdicts", 4), @("finetune.batches", 4), @("model.versions", 1))) {
    $o = Capture "docker" @("compose", "exec", "-T", "redpanda", "rpk", "topic", "create", $t[0], "-p", "$($t[1])", "-r", "1",
                            "-c", "retention.ms=86400000", "-c", "segment.bytes=16777216")
    Log "topic $($t[0]): $(if ($o -match 'OK|already exists|TOPIC_ALREADY_EXISTS') { 'ok' } else { $o })"
}

# --- 5. Python deps for streaming + model server
& $py -c "import confluent_kafka, calm_model_server, fastapi, calm_finetune" 2>$null
if ($LASTEXITCODE -ne 0) {
    $rc = Run $uv @("pip", "install", "-p", $py, "-e", "$repo\bench[timesfm,dev,stream]", "-e", "$repo\model-server[dev]",
                    "-e", "$repo\finetune-worker[dev,kafka]")
    if ($rc -ne 0) { Fail "python-deps" }
}

# --- 6. Model server on the host GPU (127.0.0.1 only: no firewall prompt; Docker Desktop
#        forwards host.docker.internal to the host's loopback)
$script:modelProc = $null
if ($Finetune) {
    # The server must watch model.versions for this run: replace any server left running.
    Get-CimInstance Win32_Process -Filter "Name='python.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -match "calm_model_server" } |
        ForEach-Object { Log "stopping model server left running (pid $($_.ProcessId))"; Stop-Process -Id $_.ProcessId -Force }
    Start-Sleep -Seconds 2
    $env:CALM_VERSIONS_BOOTSTRAP = "localhost:19092"; $env:CALM_VERSIONS_RUN_ID = $RunId
} else {
    $env:CALM_VERSIONS_BOOTSTRAP = ""; $env:CALM_VERSIONS_RUN_ID = ""
}
if (-not (Http-Ok "http://127.0.0.1:8000/health")) {
    $env:CALM_HOST = "127.0.0.1"; $env:CALM_PORT = "8000"
    & $py -c "import torch, sys; sys.exit(0 if torch.cuda.is_available() else 1)" 2>$null
    $env:CALM_DEVICE = if ($LASTEXITCODE -eq 0) { "cuda" } else { "cpu" }
    $msOut = Join-Path $logDir "model-server.log"; $msErr = Join-Path $logDir "model-server.err.log"
    Log "starting model server on $env:CALM_DEVICE (logs: $msOut)"
    $script:modelProc = Start-Process -FilePath $py -ArgumentList @("-m", "calm_model_server.app") -PassThru `
        -NoNewWindow -RedirectStandardOutput $msOut -RedirectStandardError $msErr
    if (-not (Wait-Until "model server" { Http-Ok "http://127.0.0.1:8000/health" } 300)) {
        Get-Content $msErr -Tail 30 -ErrorAction SilentlyContinue | ForEach-Object { Log "  $_" }
        Fail "model-server"
    }
}
Log ("model server: " + (Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8000/health).Content)
# Can a container reach it?
# No double quotes inside: Windows PowerShell 5.1 mangles them when calling native programs.
$probeCmd = 'exec 3<>/dev/tcp/host.docker.internal/8000 && printf ''GET /health HTTP/1.0\r\nHost: h\r\n\r\n'' >&3 && timeout 5 cat <&3'
$probe = Capture "docker" @("compose", "exec", "-T", "jobmanager", "bash", "-c", $probeCmd)
if ($probe -notmatch '"status":"ok"') { Log "container -> host model server probe: $probe"; Fail "model-server-unreachable-from-docker" }
Log "containers reach the model server"

# --- 6b. Phase 2: the LLM judge (container; the API key stays in .env and is never logged)
if ($Judge) {
    if ($JudgeLlm) { $env:CALM_JUDGE_LLM = $JudgeLlm }
    $llm = if ($env:CALM_JUDGE_LLM) { $env:CALM_JUDGE_LLM } else { "anthropic" }
    if ($llm -eq "anthropic") {
        $envFile = Join-Path $repo ".env"
        $hasKey = (Test-Path $envFile) -and (Select-String -Path $envFile -Pattern '^\s*ANTHROPIC_API_KEY\s*=\s*\S+' -Quiet)
        if (-not $hasKey) { Log "no ANTHROPIC_API_KEY in .env (copy .env.example to .env and add it)"; Fail "no-api-key" }
    }
    Log "judge LLM: $llm"
    # Rebuilt unless -SkipBuild: a rebuild re-resolves the base image, so later runs reuse the image.
    $up = if ($SkipBuild) { @("compose", "--profile", "judge", "up", "-d", "judge") } else { @("compose", "--profile", "judge", "up", "-d", "--build", "judge") }
    $rc = Run "docker" $up
    if ($rc -ne 0) { Fail "judge-up" }
    if (-not (Wait-Until "judge" { Http-Ok "http://localhost:8001/health" } 180)) {
        Run "docker" @("compose", "logs", "--no-color", "--tail", "40", "judge") | Out-Null
        Fail "judge-not-healthy"
    }
    Log ("judge: " + (Invoke-WebRequest -UseBasicParsing http://localhost:8001/health).Content)
    if (-not $SkipGolden) {
        $rc = Run "docker" @("compose", "exec", "-T", "judge", "python", "-m", "calm_judge", "golden")
        if ($rc -ne 0) { Fail "judge-golden" }
    }
}

# --- 6c. Phase 3: the fine-tune worker (native: it trains on this machine, D-29)
$script:workerProc = $null
$statusFile = Join-Path $logDir "finetune-status.json"
function Start-Worker([string]$tag) {
    Remove-Item $statusFile -ErrorAction SilentlyContinue
    $wOut = Join-Path $logDir "finetune-worker$tag.log"; $wErr = Join-Path $logDir "finetune-worker$tag.err.log"
    $wArgs = @("-m", "calm_finetune", "worker", "--bootstrap", "localhost:19092", "--device", $WorkerDevice,
               "--metrics-port", "8002", "--status", $statusFile, "--run-id", $RunId, "--keep-files", "$KeepModelFiles")
    Log ("> (background) " + $py + " " + ($wArgs -join " ") + "  (log: $wErr)")
    $script:workerProc = Start-Process -FilePath $py -ArgumentList $wArgs -PassThru -NoNewWindow `
        -RedirectStandardOutput $wOut -RedirectStandardError $wErr
    if (-not (Wait-Until "fine-tune worker" { Test-Path $statusFile } 180)) {
        Get-Content $wErr -Tail 30 -ErrorAction SilentlyContinue | ForEach-Object { Log "  $_" }
        Fail "finetune-worker"
    }
    # Self-check of the liveness test the wait step uses: it must see this worker as alive.
    & $py -c "import sys; from calm_finetune.wait import pid_alive; sys.exit(0 if pid_alive($($script:workerProc.Id)) else 1)" 2>$null
    $script:pidCheck = ($LASTEXITCODE -eq 0)
    if (-not $script:pidCheck) { Log "warning: the worker liveness check failed; a dead worker is only noticed at the timeout" }
}
function Worker-State {
    try { (Get-Content $statusFile -Raw -ErrorAction Stop | ConvertFrom-Json) } catch { $null }
}
if ($Finetune) {
    Get-CimInstance Win32_Process -Filter "Name='python.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -match "calm_finetune worker" } |
        ForEach-Object { Log "stopping worker left running (pid $($_.ProcessId))"; Stop-Process -Id $_.ProcessId -Force }
    if ($FinetuneAfterStream) { Log "fine-tune worker: starts after the stream (-FinetuneAfterStream)" }
    else { Start-Worker ""; Log "fine-tune worker: $((Worker-State).state)" }
}

# --- 7. Submit the job (cancel leftovers from earlier runs first: this is a dev cluster)
try {
    (Invoke-RestMethod "http://localhost:8081/jobs").jobs | Where-Object { $_.status -in @("RUNNING", "RESTARTING", "CREATED") } |
        ForEach-Object { Log "cancelling leftover job $($_.id)"; Invoke-RestMethod -Method Patch "http://localhost:8081/jobs/$($_.id)?mode=cancel" | Out-Null }
} catch { Log "could not list jobs: $_" }
$startMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - 60000
# As "flink", not root (docker exec's default): main() creates the Iceberg table, and the
# TaskManager, which runs as flink, must be able to write into its directories.
$jobArgs = @("compose", "exec", "-T", "--user", "flink", "jobmanager", "flink", "run", "-d", "/opt/calm-jobs/calm-job.jar",
             "--run-id", $RunId, "--bootstrap", "redpanda:9092",
             "--model-server", "http://host.docker.internal:8000", "--start-ms", "$startMs")
if (-not $NoIceberg) { $jobArgs += @("--iceberg-warehouse", "file:///warehouse") }
if ($Judge) { $jobArgs += @("--judge", "http://judge:8001") }
if ($Finetune) { $jobArgs += @("--batch-mode", "window", "--batch-size", "$BatchSize") }
elseif ($Judge) { $jobArgs += @("--batch-mode", "off") }
$sub = Capture "docker" $jobArgs
if ($sub -notmatch "JobID ([0-9a-f]{32})") { Fail "job-submit" }
$jobId = $Matches[1]
Log "job $jobId submitted"
if (-not (Wait-Until "job running" {
        try { (Invoke-RestMethod "http://localhost:8081/jobs/$jobId").state -eq "RUNNING" } catch { $false } } 120)) { Fail "job-not-running" }
Start-Sleep -Seconds 5   # let the Kafka source finish partition discovery

# --- 8. Replay + score
$replayArgs = @("-m", "calm_bench", "replay", "--set", $Set, "--run-id", $RunId,
                "--max-lateness", "$MaxLateness", "--late-fraction", "$LateFraction", "--speed", "$Speed",
                "--portion", $Portion)
$script:killedBatch = $null
if ($KillWorkerAt -gt 0) {
    # Replay in the background; once the worker is training (after KillWorkerAt s), kill it hard,
    # restart it, and check later that the batch was trained exactly once more (plan §7 acceptance).
    $rOut = Join-Path $logDir "$LogName-replay.log"; $rErr = Join-Path $logDir "$LogName-replay.err.log"
    Log ("> (background) " + $py + " " + ($replayArgs -join " "))
    $rp = Start-Process -FilePath $py -ArgumentList $replayArgs -PassThru -NoNewWindow `
        -RedirectStandardOutput $rOut -RedirectStandardError $rErr
    $null = $rp.Handle
    Start-Sleep -Seconds $KillWorkerAt
    if (Wait-Until "worker training" { $w = Worker-State; $w -and $w.state -eq "training" } 1800) {
        $w = Worker-State
        Start-Sleep -Seconds 20                 # well into the training step
        $script:killedBatch = $w.batch_id
        Log "killing the fine-tune worker (pid $($script:workerProc.Id)) while it trains $($w.batch_id)"
        Stop-Process -Id $script:workerProc.Id -Force
        Start-Sleep -Seconds 10
        Start-Worker "-2"
        Log "fine-tune worker restarted"
    } else { Log "worker never started training: no kill" }
    $rp.WaitForExit()
    Get-Content $rOut -ErrorAction SilentlyContinue | ForEach-Object { Log "  replay: $_" }
    if ($rp.ExitCode -ne 0) { Get-Content $rErr -Tail 20 | ForEach-Object { Log "  $_" }; Fail "replay (exit $($rp.ExitCode))" }
} elseif ($KillTaskManagerAt -gt 0) {
    # Replay in the background, kill the TaskManager mid-stream, bring it back, and let the
    # job restore from its last checkpoint.
    $rOut = Join-Path $logDir "$LogName-replay.log"; $rErr = Join-Path $logDir "$LogName-replay.err.log"
    Log ("> (background) " + $py + " " + ($replayArgs -join " "))
    $rp = Start-Process -FilePath $py -ArgumentList $replayArgs -PassThru -NoNewWindow `
        -RedirectStandardOutput $rOut -RedirectStandardError $rErr
    $null = $rp.Handle    # without this, Windows PowerShell loses the exit code
    Start-Sleep -Seconds $KillTaskManagerAt
    $cp = $null
    try { $cp = (Invoke-RestMethod "http://localhost:8081/jobs/$jobId/checkpoints").counts.completed } catch { }
    Log "killing taskmanager at +${KillTaskManagerAt}s (completed checkpoints so far: $cp)"
    Run "docker" @("compose", "kill", "taskmanager") | Out-Null
    Start-Sleep -Seconds 5
    Run "docker" @("compose", "up", "-d", "taskmanager") | Out-Null
    # RUNNING alone proves nothing: right after the kill the JobManager has not noticed yet.
    $restarted = Wait-Until "job restarted and running" {
        try {
            $m = Invoke-RestMethod "http://localhost:8081/jobs/$jobId/metrics?get=numRestarts"
            $st = (Invoke-RestMethod "http://localhost:8081/jobs/$jobId").state
            ([int]$m[0].value -ge 1) -and ($st -eq "RUNNING")
        } catch { $false } } 240
    if (-not $restarted) { Fail "job-did-not-restart" }
    $rp.WaitForExit()
    Get-Content $rOut -ErrorAction SilentlyContinue | ForEach-Object { Log "  replay: $_" }
    if ($rp.ExitCode -ne 0) { Get-Content $rErr -Tail 20 | ForEach-Object { Log "  $_" }; Fail "replay (exit $($rp.ExitCode))" }
    try {
        $j = Invoke-RestMethod "http://localhost:8081/jobs/$jobId/checkpoints"
        Log "checkpoints completed: $($j.counts.completed)  restored: $($j.latest.restored.id) (external path $($j.latest.restored.external_path))"
    } catch { }
} else {
    $rc = Run $py $replayArgs
    if ($rc -ne 0) { Fail "replay" }
}
if (-not $NoIceberg) {
    # Built only when missing: calm_bench is mounted, not baked in, and a rebuild would re-resolve
    # the base image and the unpinned packages.
    docker image inspect calm-scorer:local *> $null
    if ($LASTEXITCODE -ne 0) { Run "docker" @("compose", "--profile", "tools", "build", "scorer") | Out-Null }
}
$scoreRc = 0
if ($Portion -eq "all") {
    $scoreArgs = @("-m", "calm_bench", "pipeline-auc", "--set", $Set, "--run-id", $RunId)
    if ($LateFraction -gt 0) { $scoreArgs += "--check-late" }
    $rc = Run $py $scoreArgs
    $scoreRc = $rc
    if (-not $NoIceberg) {
        # Same check against the exactly-once Iceberg copy, read through its metadata (uncommitted files
        # from a failed attempt are invisible). Runs in the scorer container: the table's paths are /warehouse/...
        $iceRc = Run "docker" @("compose", "run", "--rm", "scorer", "pipeline-auc", "--source", "iceberg",
                                "--set", $Set, "--run-id", $RunId)
        Log "iceberg check exit code: $iceRc (0 = AUC exact or near and no duplicate rows)"
        if ($scoreRc -eq 0 -and $iceRc -ne 0) { $scoreRc = 10 + $iceRc }
    }
} else {
    Log "portion ${Portion}: the hold-out was not replayed, so the Phase 1 AUC check is skipped"
}
if ($Judge) {
    if ($NoIceberg) {
        Log "judge report skipped: it reads calm.verdicts (drop -NoIceberg)"
    } else {
        # Waits until every flagged point of the run has its verdict committed to calm.verdicts.
        $jrRc = Run "docker" @("compose", "run", "--rm", "scorer", "judge-report", "--run-id", $RunId, "--phase", $phaseDir,
                               "--timeout", "$JudgeTimeout", "--expect-scored", "$ExpectScored")
        Log "judge report exit code: $jrRc (0 = exactly one verdict per flagged point, 8 = stream incomplete)"
        if ($scoreRc -eq 0 -and $jrRc -ne 0) { $scoreRc = 20 + $jrRc }
        if ($Finetune -and "$jrRc" -eq "8") {
            # Fewer points scored than the stream holds: the run cannot count, so fail now instead of
            # fine-tuning on part of the stream for up to an hour (the loop retries the series).
            Fail "stream-incomplete"
        }
    }
}
if ($DumpMetrics) {
    try {
        $names = (Invoke-RestMethod "http://localhost:9090/api/v1/label/__name__/values").data |
            Where-Object { $_ -match "^(flink_|calm_)" }
        $mf = Join-Path $logDir "prom-metric-names.txt"
        Set-Content -Path $mf -Value $names -Encoding UTF8
        Log "wrote $($names.Count) metric names to $mf"
    } catch { Log "metric dump failed: $_" }
}

# --- 8b. Phase 3: wait for the last fine-tunes and swaps, record the final models
if ($Finetune) {
    $outDir = Join-Path $repo "runs\$phaseDir\$RunId"
    $msArg = @()
    if ($FinetuneAfterStream) {
        # Every verdict is in, so every batch is in finetune.batches (at-least-once sink) and nothing
        # is left to forecast: free the model server's memory before the worker starts.
        if ($script:modelProc) {
            Stop-Process -Id $script:modelProc.Id -Force -ErrorAction SilentlyContinue
            Get-CimInstance Win32_Process -Filter "Name='python.exe'" -ErrorAction SilentlyContinue |
                Where-Object { $_.CommandLine -match "calm_model_server" } |
                ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
            $script:modelProc = $null
            Log "model server stopped before fine-tuning"
        }
        Start-Worker ""
        Log "fine-tune worker: $((Worker-State).state)"
        $msArg = @("--model-server", "none") # no model server to ask which version it serves
    }
    # A worker that dies (2026-12-04: out of virtual memory mid-training) is restarted twice at most;
    # it retrains the interrupted batch once (crash safety, D-30).
    $restarts = 0
    while ($true) {
        $waitArgs = @("-m", "calm_finetune", "wait", "--run-id", $RunId, "--status", $statusFile, "--timeout", "$WaitTimeout",
                      "--out", (Join-Path $outDir "final_models.json")) + $msArg
        if ($script:pidCheck) { $waitArgs += @("--worker-pid", "$($script:workerProc.Id)") }
        $rc = Run $py $waitArgs
        if ($rc -ne 4 -or $restarts -ge 2) { break }
        $restarts++
        Log "fine-tune worker died: restart $restarts of 2"
        Get-Content (Join-Path $logDir "finetune-worker$(if ($restarts -gt 1) { "-r$($restarts - 1)" }).err.log") -Tail 5 -ErrorAction SilentlyContinue |
            ForEach-Object { Log "  worker log: $_" }
        Get-CimInstance Win32_Process -Filter "Name='python.exe'" -ErrorAction SilentlyContinue |
            Where-Object { $_.CommandLine -match "calm_finetune worker" } |
            ForEach-Object { Log "stopping worker left running (pid $($_.ProcessId))"; Stop-Process -Id $_.ProcessId -Force }
        Start-Worker "-r$restarts"
    }
    Log "wait exit code: $rc (0 = every batch trained and every final version serving; 4 = worker gone; 5 = batches lost)"
    if ($scoreRc -eq 0 -and $rc -ne 0) { $scoreRc = 30 + $rc }
    $rc = Run "docker" @("compose", "run", "--rm", "scorer", "version-timeline", "--run-id", $RunId, "--phase", $phaseDir)
    if ($script:killedBatch) {
        $fm = Get-Content (Join-Path $outDir "final_models.json") -Raw | ConvertFrom-Json
        $att = @($fm.attempts.$($script:killedBatch))
        $nv = @($fm.versions | Where-Object { $_.batch_id -eq $script:killedBatch }).Count
        $outcomes = ($att | ForEach-Object { if ($_.outcome) { $_.outcome } else { "killed" } }) -join ","
        Log "kill check: batch $($script:killedBatch): attempts $outcomes; versions $nv"
        $okAttempts = @($att | Where-Object { $_.outcome -eq "ok" }).Count
        if ($nv -ne 1 -or $okAttempts -ne 1 -or $att.Count -ne 2) { Log "kill check FAILED"; if ($scoreRc -eq 0) { $scoreRc = 40 } }
        else { Log "kill check passed: trained once after the restart, not twice" }
    }
}

# --- 9. Job metrics snapshot + cancel
# The JobManager fills its metric store lazily (at most every 10 s), so the first read is
# empty: prime it, wait, read again. Counts are network records between tasks, for the
# current attempt only (they restart from 0 after a failover).
try {
    $null = Invoke-RestMethod "http://localhost:8081/jobs/$jobId"
    Start-Sleep -Seconds 11
    $vs = (Invoke-RestMethod "http://localhost:8081/jobs/$jobId").vertices | ForEach-Object {
        $short = ($_.name -split " -> ")[0]
        "${short}: in=$($_.metrics.'read-records') out=$($_.metrics.'write-records')" }
    $vs | ForEach-Object { Log "  vertex $_" }
} catch { Log "could not read job vertices" }
$exc = $null
try { $exc = (Invoke-RestMethod "http://localhost:8081/jobs/$jobId/exceptions")."root-exception" } catch { }
if ($exc) { Log "job root exception: $exc" }
Run "docker" @("compose", "exec", "-T", "jobmanager", "flink", "cancel", $jobId) | Out-Null
if ($script:workerProc) { Stop-Process -Id $script:workerProc.Id -Force -ErrorAction SilentlyContinue; Log "fine-tune worker stopped" }
if ($script:modelProc -and -not $KeepModelServer) { Stop-Process -Id $script:modelProc.Id -Force -ErrorAction SilentlyContinue; Log "model server stopped" }
if ($Finetune) {
    # The final model on the hold-out (D-10), with the GPU to itself now
    Start-Sleep -Seconds 3
    $rc = Run $py @("-m", "calm_bench", "final-auc", "--run-id", $RunId, "--set", $Set, "--phase", $phaseDir)
    Log "final-auc exit code: $rc"
    if ($scoreRc -eq 0 -and $rc -ne 0) { $scoreRc = 50 + $rc }
}

Log "C: free $(Free-C) GB (${cStart} GB at the start)"
Log "phase exit code: $scoreRc (0 = every check passed)"
Set-Content -Path $status -Value "DONE rc=$scoreRc run=$RunId $(Get-Date -Format s)" -Encoding UTF8
exit $scoreRc
