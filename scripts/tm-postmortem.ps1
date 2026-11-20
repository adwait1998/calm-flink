# Read-only: why did the TaskManager container stop? Writes runs\logs\tm-postmortem.log.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$log = Join-Path $repo "runs\logs\tm-postmortem.log"
Set-Content -Path $log -Value "tm-postmortem $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }
Log "=== compose ps -a"
& docker compose ps -a --format "{{.Name}} {{.State}} {{.Status}}" 2>&1 | ForEach-Object { Log "  $_" }
Log "=== taskmanager state"
& docker inspect calm-taskmanager-1 --format "status={{.State.Status}} exit={{.State.ExitCode}} oomkilled={{.State.OOMKilled}} error={{.State.Error}} started={{.State.StartedAt}} finished={{.State.FinishedAt}} restarts={{.RestartCount}}" 2>&1 | ForEach-Object { Log "  $_" }
Log "=== taskmanager log (last 80, errors and memory)"
& docker compose logs --no-color --tail 4000 taskmanager 2>&1 | Select-String -Pattern "ERROR|OutOfMemory|Killed|killed|SIGTERM|SIGKILL|Terminating|shutdown|Shutting down|heartbeat|Exception" | Select-Object -Last 60 | ForEach-Object { Log "  $_" }
Log "=== taskmanager log tail"
& docker compose logs --no-color --tail 25 taskmanager 2>&1 | ForEach-Object { Log "  $_" }
Log "=== docker events (last 30 min, taskmanager)"
$since = (Get-Date).AddMinutes(-30).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss")
$p = Start-Process -FilePath docker -ArgumentList @("events", "--since", $since, "--until", "0s", "--filter", "container=calm-taskmanager-1") -NoNewWindow -PassThru -RedirectStandardOutput (Join-Path $repo "runs\logs\tm-events.txt")
$null = $p.Handle; $p.WaitForExit(15000) | Out-Null
Get-Content (Join-Path $repo "runs\logs\tm-events.txt") -ErrorAction SilentlyContinue | ForEach-Object { Log "  $_" }
Log "=== docker stats (now)"
& docker stats --no-stream --format "{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}" 2>&1 | ForEach-Object { Log "  $_" }
Log "=== host memory"
$os = Get-CimInstance Win32_OperatingSystem
Log ("  total {0:N1} GB free {1:N1} GB" -f ($os.TotalVisibleMemorySize / 1MB), ($os.FreePhysicalMemory / 1MB))
Log "done"
