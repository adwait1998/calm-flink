# Read-only: free space on C: and E:, and the size of the C: folders most likely to grow
# (Ollama models, Docker/WSL, temp, package caches). -> runs\logs\disk-check.log
$ErrorActionPreference = "SilentlyContinue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\disk-check.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
function Size-GB([string]$p) {
    if (-not (Test-Path -LiteralPath $p)) { return $null }
    $sum = (Get-ChildItem -LiteralPath $p -Recurse -Force -File -ErrorAction SilentlyContinue | Measure-Object -Property Length -Sum).Sum
    if (-not $sum) { $sum = 0 }
    return [math]::Round($sum / 1GB, 2)
}
Set-Content -Path $log -Value "disk-check $(Get-Date -Format s)" -Encoding UTF8
foreach ($d in @("C", "E")) {
    $v = Get-PSDrive -Name $d
    Out-Log ("drive ${d}: free {0:N1} GB of {1:N1} GB" -f ($v.Free / 1GB), (($v.Used + $v.Free) / 1GB))
}
$cs = Get-CimInstance Win32_ComputerSystem
$os = Get-CimInstance Win32_OperatingSystem
Out-Log ("memory: {0:N1} GB RAM, {1:N1} GB free; commit {2:N1} of {3:N1} GB" -f ($os.TotalVisibleMemorySize / 1MB), ($os.FreePhysicalMemory / 1MB), (($os.TotalVirtualMemorySize - $os.FreeVirtualMemory) / 1MB), ($os.TotalVirtualMemorySize / 1MB))
Out-Log ("pagefile: system-managed=" + $cs.AutomaticManagedPagefile)
Get-CimInstance Win32_PageFileUsage | ForEach-Object { Out-Log ("  {0}: allocated {1:N1} GB, in use {2:N1} GB, peak {3:N1} GB" -f $_.Name, ($_.AllocatedBaseSize / 1KB), ($_.CurrentUsage / 1KB), ($_.PeakUsage / 1KB)) }
Get-CimInstance Win32_PageFileSetting | ForEach-Object { Out-Log ("  setting {0}: initial {1} MB, max {2} MB" -f $_.Name, $_.InitialSize, $_.MaximumSize) }
Get-Process -Name vmmem, vmmemWSL, python, java, ollama -ErrorAction SilentlyContinue | Sort-Object WorkingSet64 -Descending | Select-Object -First 8 | ForEach-Object { Out-Log ("  process {0} (pid {1}): {2:N2} GB working set" -f $_.ProcessName, $_.Id, ($_.WorkingSet64 / 1GB)) }
$userTemp = [Environment]::GetEnvironmentVariable("TEMP", "User")
Out-Log "user TEMP=$userTemp"
Out-Log ("OLLAMA_MODELS user=" + [Environment]::GetEnvironmentVariable("OLLAMA_MODELS", "User") + " machine=" + [Environment]::GetEnvironmentVariable("OLLAMA_MODELS", "Machine"))
Out-Log ("HF_HOME user=" + [Environment]::GetEnvironmentVariable("HF_HOME", "User"))
$u = $env:USERPROFILE; $la = $env:LOCALAPPDATA; $ra = $env:APPDATA
$dirs = @(
    "$u\.ollama", "$la\Ollama", "$la\Programs\Ollama",
    "$la\Docker", "C:\ProgramData\DockerDesktop", "$ra\Docker",
    "$la\Temp", "C:\Windows\Temp",
    "$u\.cache", "$la\pip\Cache", "$la\uv", "$u\.m2", "$u\.conda", "$u\.cursor", "$u\.vscode",
    "$ra\Claude", "$la\AnthropicClaude", "$la\Claude",
    "$u\Downloads"
)
foreach ($p in $dirs) {
    $g = Size-GB $p
    if ($g -ne $null) { Out-Log ("{0,8:N2} GB  {1}" -f $g, $p) } else { Out-Log ("     n/a    {0}" -f $p) }
}
Out-Log "WSL distros (registry):"
Get-ChildItem "HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss" | ForEach-Object {
    $n = $_.GetValue("DistributionName"); $b = $_.GetValue("BasePath")
    $vhd = Get-ChildItem -LiteralPath ($b -replace '^\\\\\?\\', '') -Filter *.vhdx -ErrorAction SilentlyContinue | Measure-Object -Property Length -Sum
    Out-Log ("  {0}  {1}  vhdx {2:N2} GB" -f $n, $b, ($vhd.Sum / 1GB))
}
Out-Log "largest folders directly under ${la}:"
Get-ChildItem -LiteralPath $la -Directory -Force | ForEach-Object {
    [pscustomobject]@{ GB = (Size-GB $_.FullName); Path = $_.FullName }
} | Sort-Object GB -Descending | Select-Object -First 12 | ForEach-Object { Out-Log ("{0,8:N2} GB  {1}" -f $_.GB, $_.Path) }
$shell = New-Object -ComObject Shell.Application
$rb = $shell.Namespace(10).Items() | Measure-Object -Property Size -Sum
Out-Log ("recycle bin: {0} items, {1:N2} GB" -f $rb.Count, ($rb.Sum / 1GB))
Out-Log "done"
