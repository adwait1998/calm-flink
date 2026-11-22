# Read-only: what is taking C: space. Recycle bin items, big recent files, subfolder sizes.
# -> runs\logs\disk-deep.log
param([int]$Days = 3, [int]$MinMB = 200)
$ErrorActionPreference = "SilentlyContinue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\disk-deep.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value $s -Encoding UTF8 }
function Size-GB([string]$p) {
    $sum = (Get-ChildItem -LiteralPath $p -Recurse -Force -File -ErrorAction SilentlyContinue | Measure-Object -Property Length -Sum).Sum
    if (-not $sum) { $sum = 0 }
    return [math]::Round($sum / 1GB, 2)
}
function Sub-Sizes([string]$p, [int]$n) {
    Out-Log "subfolders of ${p}:"
    Get-ChildItem -LiteralPath $p -Directory -Force | ForEach-Object {
        [pscustomobject]@{ GB = (Size-GB $_.FullName); Path = $_.FullName }
    } | Sort-Object GB -Descending | Select-Object -First $n | ForEach-Object { Out-Log ("{0,8:N2} GB  {1}" -f $_.GB, $_.Path) }
}
Set-Content -Path $log -Value "disk-deep $(Get-Date -Format s)" -Encoding UTF8
$v = Get-PSDrive -Name C
Out-Log ("drive C: free {0:N1} GB" -f ($v.Free / 1GB))
Out-Log "recycle bin items (size, deleted from, deleted on, name):"
$shell = New-Object -ComObject Shell.Application
$bin = $shell.Namespace(10)
$bin.Items() | ForEach-Object {
    [pscustomobject]@{ MB = [math]::Round($_.Size / 1MB, 1); From = $_.ExtendedProperty("System.Recycle.DeletedFrom");
        When = $_.ExtendedProperty("System.Recycle.DateDeleted"); Name = $_.Name }
} | Sort-Object MB -Descending | ForEach-Object { Out-Log ("{0,10:N1} MB  {1}  {2}  {3}" -f $_.MB, $_.From, $_.When, $_.Name) }
Out-Log "C:\ root files:"
Get-ChildItem -LiteralPath "C:\" -Force -File | ForEach-Object { Out-Log ("{0,8:N2} GB  {1}" -f ($_.Length / 1GB), $_.FullName) }
Sub-Sizes "$env:LOCALAPPDATA\Claude-Data" 8
Sub-Sizes "$env:LOCALAPPDATA\Programs" 8
Sub-Sizes "$env:LOCALAPPDATA\Google" 4
Sub-Sizes $env:USERPROFILE 15
Out-Log ("files over $MinMB MB changed in the last $Days days under " + $env:USERPROFILE + " and C:\ProgramData:")
$since = (Get-Date).AddDays(-$Days)
foreach ($root in @($env:USERPROFILE, "C:\ProgramData")) {
    Get-ChildItem -LiteralPath $root -Recurse -Force -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Length -gt ($MinMB * 1MB) -and $_.LastWriteTime -gt $since } |
        Sort-Object Length -Descending | Select-Object -First 25 |
        ForEach-Object { Out-Log ("{0,8:N2} GB  {1}  {2}" -f ($_.Length / 1GB), $_.LastWriteTime.ToString("s"), $_.FullName) }
}
Out-Log "done"
