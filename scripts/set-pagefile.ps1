# Set the Windows page file: one fixed-size page file on -Drive (initial = max = -SizeMB, so it never
# has to grow mid-run) and none elsewhere; or -Automatic to hand it back to Windows. Needs
# administrator rights, so it restarts itself elevated (Windows asks first). Applies after a restart.
#   set-pagefile-c16.cmd = -Drive C -SizeMB 16384.   Log: runs\logs\set-pagefile.log
# (A page file on E: does not work on this laptop: E: is BitLocker-encrypted and unlocks only after
#  Windows creates its page files at boot, so Windows falls back to a temporary one on C:.)
param([string]$Drive = "C", [int]$SizeMB = 16384, [switch]$Automatic, [switch]$Elevated)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\set-pagefile.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value "[$(Get-Date -Format HH:mm:ss)] $s" -Encoding UTF8 }
$me = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $me.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    if ($Elevated) { Out-Log "still not elevated: stopping"; exit 1 }
    Set-Content -Path $log -Value "set-pagefile $(Get-Date -Format s)" -Encoding UTF8
    Out-Log "asking Windows for administrator rights"
    $a = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$PSCommandPath`"", "-Elevated", "-Drive", $Drive, "-SizeMB", "$SizeMB")
    if ($Automatic) { $a += "-Automatic" }
    try { Start-Process powershell.exe -Verb RunAs -ArgumentList $a } catch { Out-Log "not elevated (the prompt was declined?): $_"; exit 1 }
    exit 0
}
function Show-State([string]$when) {
    $cs = Get-CimInstance Win32_ComputerSystem
    Out-Log "${when}: automatically managed = $($cs.AutomaticManagedPagefile)"
    Get-CimInstance Win32_PageFileSetting | ForEach-Object { Out-Log "  setting $($_.Name): initial $($_.InitialSize) MB, max $($_.MaximumSize) MB" }
    Get-CimInstance Win32_PageFileUsage | ForEach-Object { Out-Log "  in use until the restart: $($_.Name), $($_.AllocatedBaseSize) MB, temporary $($_.TempPageFile)" }
}
try {
    Show-State "before"
    $cs = Get-CimInstance Win32_ComputerSystem
    if ($Automatic) {
        Get-CimInstance Win32_PageFileSetting | Remove-CimInstance
        Set-CimInstance -InputObject $cs -Property @{ AutomaticManagedPagefile = $true }
    } else {
        $name = "${Drive}:\pagefile.sys"
        if (-not (Test-Path "${Drive}:\")) { throw "drive ${Drive}: not found" }
        # Space at the restart: free now plus the page file(s) on that drive now, which go away.
        $nowMB = (Get-CimInstance Win32_PageFileUsage | Where-Object { $_.Name -like "${Drive}:*" } | Measure-Object -Property AllocatedBaseSize -Sum).Sum
        $freeMB = [math]::Floor((Get-PSDrive -Name $Drive).Free / 1MB)
        $leftMB = $freeMB + [int]$nowMB - $SizeMB
        Out-Log "${Drive}: $freeMB MB free + $([int]$nowMB) MB of page file now -> $leftMB MB free after the restart"
        if ($leftMB -lt 5120) { throw "that would leave under 5 GB free on ${Drive}:" }
        if ($cs.AutomaticManagedPagefile) { Set-CimInstance -InputObject $cs -Property @{ AutomaticManagedPagefile = $false } }
        if (-not (Get-CimInstance Win32_PageFileSetting | Where-Object { $_.Name -ieq $name })) {
            New-CimInstance -ClassName Win32_PageFileSetting -Property @{ Name = $name } | Out-Null
        }
        $p = Get-CimInstance Win32_PageFileSetting | Where-Object { $_.Name -ieq $name }
        Set-CimInstance -InputObject $p -Property @{ InitialSize = [uint32]$SizeMB; MaximumSize = [uint32]$SizeMB }
        if (-not (Get-CimInstance Win32_PageFileSetting | Where-Object { $_.Name -ieq $name -and $_.InitialSize -eq $SizeMB })) {
            throw "the $name setting did not stick"
        }
        Get-CimInstance Win32_PageFileSetting | Where-Object { $_.Name -ine $name } | Remove-CimInstance
    }
    Show-State "after (applies at the next restart)"
    Out-Log "done: restart Windows to apply"
} catch {
    Out-Log "FAILED: $_"
    try {
        if (-not (Get-CimInstance Win32_PageFileSetting)) {
            Set-CimInstance -InputObject (Get-CimInstance Win32_ComputerSystem) -Property @{ AutomaticManagedPagefile = $true }
            Out-Log "put back: page file managed automatically"
        }
    } catch { Out-Log "could not put a setting back: $_" }
    exit 1
}
