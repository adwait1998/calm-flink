$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\docker-window.log"
Set-Content -Path $log -Value "docker-window $(Get-Date -Format s)" -Encoding UTF8
Add-Type @"
using System;
using System.Runtime.InteropServices;
public static class Win {
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int cmd);
  [DllImport("user32.dll")] public static extern bool SetWindowPos(IntPtr h, IntPtr after, int x, int y, int cx, int cy, uint flags);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
  [StructLayout(LayoutKind.Sequential)] public struct RECT { public int L, T, R, B; }
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
}
"@
$x = 60
Get-Process -Name "Docker Desktop" -ErrorAction SilentlyContinue | Where-Object { $_.MainWindowHandle -ne 0 } | ForEach-Object {
    $h = $_.MainWindowHandle
    $r = New-Object Win+RECT
    [void][Win]::GetWindowRect($h, [ref]$r)
    Add-Content -Path $log -Value ("before: '{0}' at {1},{2} - {3},{4}" -f $_.MainWindowTitle, $r.L, $r.T, $r.R, $r.B) -Encoding UTF8
    [void][Win]::ShowWindow($h, 9)                       # SW_RESTORE
    [void][Win]::SetWindowPos($h, [IntPtr]::Zero, $x, 60, 1100, 720, 0x0040)   # SWP_SHOWWINDOW
    # Raise above other windows: topmost on, then off, then ask for the foreground.
    [void][Win]::SetWindowPos($h, [IntPtr](-1), 0, 0, 0, 0, 0x0043)   # HWND_TOPMOST, NOMOVE|NOSIZE|SHOW
    [void][Win]::SetWindowPos($h, [IntPtr](-2), 0, 0, 0, 0, 0x0043)   # HWND_NOTOPMOST
    [void][Win]::SetForegroundWindow($h)
    [void][Win]::GetWindowRect($h, [ref]$r)
    Add-Content -Path $log -Value ("after:  '{0}' at {1},{2} - {3},{4}" -f $_.MainWindowTitle, $r.L, $r.T, $r.R, $r.B) -Encoding UTF8
    $x += 80
}
Add-Content -Path $log -Value "done" -Encoding UTF8
