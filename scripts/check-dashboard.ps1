# Check the Grafana dashboard: provisioned, every panel query returns data, and a screenshot
# of it over the last pipeline run (headless Edge). Needs the stack up. Launched by check-dashboard.cmd.
# Writes runs\logs\check-dashboard-latest.log and runs\logs\grafana-dashboard.png.
param([string]$FromStatus = "phase1-tmkill", [int]$Width = 1600, [int]$Height = 1600)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$logDir = Join-Path $repo "runs\logs"
$log = Join-Path $logDir "check-dashboard-latest.log"
$status = Join-Path $logDir "check-dashboard-status.txt"
Set-Content -Path $log -Value "" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { $l = "[$(Get-Date -Format HH:mm:ss)] $m"; Write-Host $l; Add-Content -Path $log -Value $l -Encoding UTF8 }

# 1. Provisioned? Grafana provisions dashboards at startup; on Docker Desktop it does not reliably
#    notice files added or changed later through the Windows bind mount, so restart it first.
function Find-Dashboard {
    try {
        $d = Invoke-RestMethod "http://localhost:3000/api/dashboards/uid/calm-pipeline"
        Log "grafana: '$($d.dashboard.title)' in folder '$($d.meta.folderTitle)', $($d.dashboard.panels.Count) panels, version $($d.dashboard.version)"
        return $true
    } catch { $script:err = "$_"; return $false }
}
Log "restarting grafana so it re-reads infra/grafana/provisioning"
& docker compose restart grafana 2>&1 | ForEach-Object { Log "  $_" }
$ok = $false
for ($i = 0; $i -lt 24 -and -not $ok; $i++) { Start-Sleep -Seconds 5; $ok = Find-Dashboard }
if (-not $ok) {
    Log "grafana: dashboard calm-pipeline not found: $err"
    try { (Invoke-RestMethod "http://localhost:3000/api/search").ForEach({ Log "  search: $($_.type) '$($_.title)' uid=$($_.uid)" }) } catch { Log "  search failed: $_" }
    & docker compose exec -T grafana ls -la /var/lib/grafana/dashboards /etc/grafana/provisioning/dashboards 2>&1 | ForEach-Object { Log "  $_" }
    & docker compose logs grafana --tail 400 2>&1 | Select-String -Pattern "provision|dashboard|error" | Select-Object -Last 40 | ForEach-Object { Log "  $_" }
    Set-Content -Path $status -Value "FAILED not-provisioned" -Encoding UTF8; exit 2
}

# 2. Time range of the last run, from its status file (run id = start time, DONE line = end time)
$txt = Get-Content (Join-Path $logDir "$FromStatus-status.txt") -Raw -ErrorAction SilentlyContinue
if ($txt -notmatch "run=p\d-(\d{8}-\d{6}) (\S+)") { Log "no finished run in $FromStatus-status.txt"; Set-Content -Path $status -Value "FAILED no-run" -Encoding UTF8; exit 2 }
$t0 = [datetime]::ParseExact($Matches[1], "yyyyMMdd-HHmmss", $null).AddMinutes(-1)
$t1 = [datetime]::Parse($Matches[2]).AddMinutes(1)
$fromMs = ([DateTimeOffset]$t0).ToUnixTimeMilliseconds(); $toMs = ([DateTimeOffset]$t1).ToUnixTimeMilliseconds()
$minutes = [math]::Ceiling(((Get-Date) - $t0).TotalMinutes) + 1
Log "last run: $($t0.ToString('s')) .. $($t1.ToString('s')) (checking the last $minutes min)"

# 3. Every panel query returns data
$py = Join-Path $repo ".venv\Scripts\python.exe"
& $py -m calm_bench check-dashboard --minutes $minutes 2>&1 | ForEach-Object { $s = "$_"; Write-Host $s; Add-Content -Path $log -Value $s -Encoding UTF8 }
$rc = $LASTEXITCODE
Log "check-dashboard exit code: $rc"

# 4. Screenshot (headless Edge, profile and cache on E:)
$edge = @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe", "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe") |
    Where-Object { Test-Path $_ } | Select-Object -First 1
$png = Join-Path $logDir "grafana-dashboard.png"
if ($edge) {
    Remove-Item $png -ErrorAction SilentlyContinue
    $url = "http://localhost:3000/d/calm-pipeline/calm-pipeline?orgId=1&from=$fromMs&to=$toMs&kiosk&theme=dark"
    $args2 = @("--headless=new", "--disable-gpu", "--hide-scrollbars", "--no-first-run", "--mute-audio",
               "--user-data-dir=$DevCache\edge-headless", "--window-size=$Width,$Height",
               "--virtual-time-budget=30000", "--screenshot=$png", $url)
    $p = Start-Process -FilePath $edge -ArgumentList $args2 -PassThru -WindowStyle Hidden
    $null = $p.Handle
    if (-not $p.WaitForExit(120000)) { $p.Kill(); Log "edge timed out" }
    if (Test-Path $png) { Log ("screenshot: $png ({0:N0} KB)" -f ((Get-Item $png).Length / 1KB)) } else { Log "screenshot failed" }
} else { Log "msedge.exe not found: no screenshot" }
Set-Content -Path $status -Value "DONE rc=$rc $(Get-Date -Format s)" -Encoding UTF8
exit $rc
