# Read-only: what grew on C: recently -> runs\logs\c-growth.log
$ErrorActionPreference = "SilentlyContinue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\c-growth.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
Set-Content -Path $log -Value "c-growth $(Get-Date -Format s)" -Encoding UTF8
Out-Log ("C: free {0:N1} GB" -f ((Get-PSDrive -Name C).Free / 1GB))
foreach ($f in @("C:\pagefile.sys", "C:\hiberfil.sys", "C:\swapfile.sys", "C:\Windows\MEMORY.DMP")) {
    $i = Get-Item -LiteralPath $f -Force; if ($i) { Out-Log ("{0,8:N2} GB  {1}" -f ($i.Length / 1GB), $f) } }
function Size-GB([string]$p) { $s = (Get-ChildItem -LiteralPath $p -Recurse -Force -File | Measure-Object -Property Length -Sum).Sum; [math]::Round($s / 1GB, 2) }
$u = $env:USERPROFILE; $la = $env:LOCALAPPDATA
foreach ($p in @("$la\Temp", "$la\CrashDumps", "$la\Temp\wsl-crashes", "$la\Docker", "$la\Claude-Data", "$la\AnthropicClaude",
                 "C:\ProgramData\Microsoft\Windows\WER", "C:\Windows\Minidump", "C:\Windows\Temp",
                 "C:\Windows\SoftwareDistribution\Download", "C:\ProgramData\DockerDesktop", "$u\.docker")) {
    if (Test-Path -LiteralPath $p) { Out-Log ("{0,8:N2} GB  {1}" -f (Size-GB $p), $p) } }
Out-Log "files over 50 MB on C: written in the last 14 hours (user profile, ProgramData, Windows\Temp):"
$since = (Get-Date).AddHours(-14)
foreach ($root in @($u, "C:\ProgramData", "C:\Windows\Temp", "C:\Windows\Minidump", "C:\Windows\LiveKernelReports")) {
    Get-ChildItem -LiteralPath $root -Recurse -Force -File |
        Where-Object { $_.LastWriteTime -gt $since -and $_.Length -gt 50MB } |
        Sort-Object Length -Descending | Select-Object -First 15 |
        ForEach-Object { Out-Log ("{0,8:N2} GB  {1}  {2}" -f ($_.Length / 1GB), $_.LastWriteTime, $_.FullName) }
}
Out-Log "shadow copies:"
& vssadmin list shadowstorage 2>&1 | ForEach-Object { Out-Log "  $_" }
Out-Log "done"
