$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\docker-info.log"
Set-Content -Path $log -Value "docker-info $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }
foreach ($f in @("$env:APPDATA\Docker\settings-store.json", "$env:APPDATA\Docker\settings.json")) {
    if (Test-Path $f) {
        Log "=== $f"
        $j = Get-Content $f -Raw | ConvertFrom-Json
        $j.PSObject.Properties | Where-Object { $_.Name -match "(?i)dir|folder|disk|data|wsl|vhd|path" } |
            ForEach-Object { Log "  $($_.Name) = $($_.Value)" }
        Log "  (all keys: $(($j.PSObject.Properties.Name) -join ', '))"
    } else { Log "=== $f missing" }
}
Log "=== disk files under $env:LOCALAPPDATA\Docker"
Get-ChildItem "$env:LOCALAPPDATA\Docker" -Recurse -File -Include *.vhdx -ErrorAction SilentlyContinue |
    ForEach-Object { Log ("  {0}  {1:N2} GB" -f $_.FullName, ($_.Length / 1GB)) }
foreach ($d in @("E:\DockerData", "E:\DockerDesktopWSL")) {
    Log "=== files under $d"
    Get-ChildItem $d -Recurse -File -ErrorAction SilentlyContinue |
        ForEach-Object { Log ("  {0}  {1:N2} GB" -f $_.FullName, ($_.Length / 1GB)) }
}
Log "=== docker engine"
$dx = Get-Command docker.exe -ErrorAction SilentlyContinue
if ($dx) {
    & docker.exe info --format "server={{.ServerVersion}} root={{.DockerRootDir}} mem={{.MemTotal}} cpus={{.NCPU}}" 2>&1 | ForEach-Object { Log "  $_" }
    & docker.exe ps -a --format "{{.Names}} {{.Status}}" 2>&1 | ForEach-Object { Log "  ps: $_" }
    & docker.exe volume ls --format "{{.Name}}" 2>&1 | ForEach-Object { Log "  vol: $_" }
} else { Log "  docker.exe not on PATH" }
Log "=== processes"
Get-Process | Where-Object { $_.ProcessName -match "(?i)docker|vmmem|wsl" } | ForEach-Object { Log "  $($_.Id) $($_.ProcessName) $($_.MainWindowTitle)" }
Log "=== wsl -l -v"
wsl.exe -l -v 2>&1 | ForEach-Object { Log ("  " + ("$_" -replace "`0", "")) }
Log ("C: free {0:N1} GB" -f ((Get-PSDrive C).Free / 1GB))
Log ("E: free {0:N1} GB" -f ((Get-PSDrive E).Free / 1GB))
Log "done"
