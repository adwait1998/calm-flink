# Read-only: why the page file is where it is (boot time, fast startup, E:'s file system, the
# page file settings, files on disk, recent page-file events) -> runs\logs\pagefile-check.log
$ErrorActionPreference = "SilentlyContinue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\pagefile-check.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
Set-Content -Path $log -Value "pagefile-check $(Get-Date -Format s)" -Encoding UTF8
$os = Get-CimInstance Win32_OperatingSystem
Out-Log "last boot: $($os.LastBootUpTime)"
$hb = (Get-ItemProperty "HKLM:\SYSTEM\CurrentControlSet\Control\Session Manager\Power").HiberbootEnabled
Out-Log "fast startup (HiberbootEnabled): $hb"
$mm = Get-ItemProperty "HKLM:\SYSTEM\CurrentControlSet\Control\Session Manager\Memory Management"
Out-Log ("registry PagingFiles: " + (($mm.PagingFiles) -join " | ") + "; ExistingPageFiles: " + (($mm.ExistingPageFiles) -join " | "))
Get-Volume -DriveLetter C, E | ForEach-Object { Out-Log ("volume {0}: {1}, {2}, drive type {3}, health {4}" -f $_.DriveLetter, $_.FileSystemType, $_.FileSystemLabel, $_.DriveType, $_.HealthStatus) }
Get-Partition -DriveLetter E | ForEach-Object { Out-Log ("E: disk {0}, partition {1}" -f $_.DiskNumber, $_.PartitionNumber); $d = Get-Disk -Number $_.DiskNumber; Out-Log ("  disk: {0}, bus {1}, {2:N0} GB" -f $d.FriendlyName, $d.BusType, ($d.Size / 1GB)) }
Get-Partition -DriveLetter C | ForEach-Object { Out-Log ("C: disk {0}" -f $_.DiskNumber) }
Get-BitLockerVolume -MountPoint "E:" | ForEach-Object { Out-Log ("E: BitLocker {0}, lock {1}, auto-unlock {2}" -f $_.ProtectionStatus, $_.LockStatus, $_.AutoUnlockEnabled) }
foreach ($p in @("C:\pagefile.sys", "E:\pagefile.sys")) {
    $f = Get-Item -LiteralPath $p -Force
    if ($f) { Out-Log ("file {0}: {1:N1} GB, modified {2}" -f $p, ($f.Length / 1GB), $f.LastWriteTime) } else { Out-Log "file ${p}: not there" }
}
$cs = Get-CimInstance Win32_ComputerSystem
Out-Log "automatic: $($cs.AutomaticManagedPagefile)"
Get-CimInstance Win32_PageFileSetting | ForEach-Object { Out-Log "setting $($_.Name): $($_.InitialSize)/$($_.MaximumSize) MB" }
Get-CimInstance Win32_PageFileUsage | ForEach-Object { Out-Log "in use $($_.Name): allocated $($_.AllocatedBaseSize) MB, temp $($_.TempPageFile)" }
Out-Log "page file events in the System log since yesterday:"
Get-WinEvent -FilterHashtable @{ LogName = "System"; StartTime = (Get-Date).AddDays(-1) } -MaxEvents 4000 |
    Where-Object { $_.Message -match "paging file|pagefile" } | Select-Object -First 10 |
    ForEach-Object { Out-Log ("  {0} id {1} {2}: {3}" -f $_.TimeCreated, $_.Id, $_.ProviderName, (($_.Message -split "`n")[0]).Trim()) }
Out-Log "restart/shutdown events since yesterday:"
Get-WinEvent -FilterHashtable @{ LogName = "System"; Id = 1074, 6005, 6006, 6008, 27, 107; StartTime = (Get-Date).AddDays(-1) } -MaxEvents 20 |
    ForEach-Object { Out-Log ("  {0} id {1} {2}: {3}" -f $_.TimeCreated, $_.Id, $_.ProviderName, (($_.Message -split "`n")[0]).Trim()) }
Out-Log "done"
