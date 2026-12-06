# Read-only: memory, page file, paging rate and the processes holding the most memory
# -> runs\logs\mem-check.log
$ErrorActionPreference = "SilentlyContinue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\mem-check.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
Set-Content -Path $log -Value "mem-check $(Get-Date -Format s)" -Encoding UTF8
$os = Get-CimInstance Win32_OperatingSystem
Out-Log ("RAM {0:N1} GB, free {1:N1} GB; commit {2:N1} of {3:N1} GB; C: free {4:N1} GB" -f ($os.TotalVisibleMemorySize / 1MB),
    ($os.FreePhysicalMemory / 1MB), (($os.TotalVirtualMemorySize - $os.FreeVirtualMemory) / 1MB), ($os.TotalVirtualMemorySize / 1MB),
    ((Get-PSDrive -Name C).Free / 1GB))
Get-CimInstance Win32_PageFileUsage | ForEach-Object { Out-Log ("page file {0}: allocated {1:N1} GB, in use {2:N1} GB, peak {3:N1} GB" -f $_.Name, ($_.AllocatedBaseSize / 1KB), ($_.CurrentUsage / 1KB), ($_.PeakUsage / 1KB)) }
$m = Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory
Out-Log ("available {0:N1} GB, pages/s {1}, hard faults (page reads)/s {2}, modified list {3:N2} GB, committed {4:N1} GB" -f ($m.AvailableMBytes / 1KB),
    $m.PagesPersec, $m.PageReadsPersec, ($m.ModifiedPageListBytes / 1GB), ($m.CommittedBytes / 1GB))
$cpu = Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor -Filter "Name='_Total'"
Out-Log ("CPU {0}%" -f $cpu.PercentProcessorTime)
Out-Log "top processes by private (committed) memory:"
Get-Process | Sort-Object PrivateMemorySize64 -Descending | Select-Object -First 18 | ForEach-Object {
    Out-Log ("  {0,-30} pid {1,6}  private {2,6:N2} GB  working set {3,6:N2} GB  cpu {4,9:N0} s" -f $_.ProcessName, $_.Id,
        ($_.PrivateMemorySize64 / 1GB), ($_.WorkingSet64 / 1GB), $_.CPU) }
Out-Log "python processes:"
Get-CimInstance Win32_Process -Filter "Name='python.exe'" | ForEach-Object {
    $p = Get-Process -Id $_.ProcessId
    $c = "$($_.CommandLine)"
    Out-Log ("  pid {0} (parent {1}) private {2:N2} GB ws {3:N2} GB cpu {4:N0} s: {5}" -f $_.ProcessId, $_.ParentProcessId,
        ($p.PrivateMemorySize64 / 1GB), ($p.WorkingSet64 / 1GB), $p.CPU, $c.Substring(0, [Math]::Min(150, $c.Length))) }
Out-Log "done"
