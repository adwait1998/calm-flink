# Read-only environment check for Phase 1. Installs nothing, changes nothing.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$logDir = Join-Path $repo "runs\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir "env-check.log"
Set-Content -Path $log -Value "env check $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Write-Host $m; Add-Content -Path $log -Value $m -Encoding UTF8 }
function Try-Run([string]$label, [scriptblock]$sb) {
    Log "=== $label"
    try { & $sb 2>&1 | ForEach-Object { Log ("  " + "$_") } } catch { Log "  ERROR: $_" }
}

Try-Run "os" { (Get-CimInstance Win32_OperatingSystem) | ForEach-Object { "$($_.Caption) $($_.Version) build $($_.BuildNumber)" } }
Try-Run "cpu" { Get-CimInstance Win32_Processor | ForEach-Object { "$($_.Name) cores=$($_.NumberOfCores) threads=$($_.NumberOfLogicalProcessors) virtualization_firmware=$($_.VirtualizationFirmwareEnabled)" } }
Try-Run "ram" { $os = Get-CimInstance Win32_OperatingSystem; "total_gb={0:N1} free_gb={1:N1}" -f ($os.TotalVisibleMemorySize/1MB), ($os.FreePhysicalMemory/1MB) }
Try-Run "hypervisor" { (Get-CimInstance Win32_ComputerSystem) | ForEach-Object { "hypervisor_present=$($_.HypervisorPresent)" } }
Try-Run "disks" { Get-PSDrive -PSProvider FileSystem | Where-Object { $_.Used -ne $null } | ForEach-Object { "{0}: free_gb={1:N0} used_gb={2:N0}" -f $_.Name, ($_.Free/1GB), ($_.Used/1GB) } }
Try-Run "wsl --status" { wsl.exe --status }
Try-Run "wsl -l -v" { wsl.exe -l -v }
Try-Run "wsl --version" { wsl.exe --version }
Try-Run "docker version" { docker version }
Try-Run "docker info (short)" { docker info --format "{{.ServerVersion}} cpus={{.NCPU}} mem={{.MemTotal}} os={{.OperatingSystem}}" }
Try-Run "docker compose version" { docker compose version }
Try-Run "Docker Desktop installed?" { Test-Path "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe" }
Try-Run "java -version" { java -version }
Try-Run "mvn -v" { mvn -v }
Try-Run "git --version" { git --version }
Try-Run "nvidia-smi" { nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv }
Log "done"
