# Moves the project's caches from C: to E:\DevCache and rebuilds .venv on an E:-resident Python.
# Moves (robocopy /MOVE) rather than deletes; the old .venv and the old uv Python are removed only
# after the new environment is verified.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\move-to-e.log"
$status = Join-Path $repo "runs\logs\move-to-e-status.txt"
Set-Content -Path $log -Value "move-to-e $(Get-Date -Format s)" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING" -Encoding UTF8
function Log([string]$m) { $l = "[$(Get-Date -Format HH:mm:ss)] $m"; Write-Host $l; Add-Content -Path $log -Value $l -Encoding UTF8 }
function Run([string]$exe, [string[]]$argv) {
    Log ("> " + $exe + " " + ($argv -join " "))
    & $exe @argv 2>&1 | ForEach-Object { $s = "$_"; Write-Host $s; Add-Content -Path $log -Value $s -Encoding UTF8 }
    return $LASTEXITCODE
}
function Fail([string]$step) { Log "FAILED: $step"; Set-Content -Path $status -Value "FAILED $step" -Encoding UTF8; exit 1 }
function Gb([string]$p) {
    if (-not (Test-Path $p)) { return "absent" }
    $s = (Get-ChildItem $p -Recurse -File -Force -ErrorAction SilentlyContinue | Measure-Object Length -Sum).Sum
    return ("{0:N2} GB" -f ($s / 1GB))
}
function CFree { "{0:N1} GB" -f ((Get-PSDrive C).Free / 1GB) }
function Move-Dir([string]$src, [string]$dst, [string]$what) {
    if (-not (Test-Path $src)) { Log "${what}: nothing at $src"; return }
    Log "${what}: moving $(Gb $src) from $src to $dst"
    & robocopy $src $dst /E /MOVE /SL /R:1 /W:1 /NFL /NDL /NP /NJH 2>&1 | ForEach-Object { Add-Content -Path $log -Value "  $_" -Encoding UTF8 }
    if ($LASTEXITCODE -ge 8) { Fail "robocopy $what (exit $LASTEXITCODE)" }
    Log "${what}: done ($(Gb $dst) at destination)"
}

Log "C: free before: $(CFree)"

# Nothing of ours may be running while files move.
Get-CimInstance Win32_Process | Where-Object { $_.ProcessId -ne $PID } | Where-Object {
    ($_.Name -eq "python.exe" -and $_.CommandLine -match "calm_model_server|calm_bench") -or
    ($_.Name -eq "powershell.exe" -and $_.CommandLine -match "\\(phase1|run-phase0-logged)\.ps1") } |
    ForEach-Object { Log "stopping $($_.ProcessId) $($_.Name)"; Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }

# 1. uv's download cache (PyTorch wheels etc.)
Move-Dir "$env:LOCALAPPDATA\uv\cache" $env:UV_CACHE_DIR "uv cache"
# 2. TimesFM weights (only this model; other Hugging Face models stay put). The C: cache is made
#    of symbolic links, which this account may not recreate, so copy real file contents, verify
#    the weights, then remove the C: copy. If copying fails, download straight into E:.
$m = "models--google--timesfm-1.0-200m-pytorch"
$hfSrc = "$env:USERPROFILE\.cache\huggingface\hub\$m"
$hfDst = "$env:HF_HOME\hub\$m"
function Weights-OnE {
    $f = Get-ChildItem "$hfDst\snapshots" -Recurse -Filter "torch_model.ckpt" -ErrorAction SilentlyContinue | Select-Object -First 1
    return ($f -and $f.Length -gt 100MB)
}
if (-not (Weights-OnE) -and (Test-Path $hfSrc)) {
    Log "TimesFM weights: copying file contents from $hfSrc to $hfDst"
    & robocopy $hfSrc $hfDst /E /R:1 /W:1 /NFL /NDL /NP /NJH 2>&1 | ForEach-Object { Add-Content -Path $log -Value "  $_" -Encoding UTF8 }
    Log "TimesFM weights: robocopy exit $LASTEXITCODE"
}
if (-not (Weights-OnE)) {
    Log "TimesFM weights: downloading into $env:HF_HOME"
    $tmpPy = Join-Path $repo ".venv\Scripts\python.exe"
    if (-not (Test-Path $tmpPy)) { $tmpPy = Join-Path $repo ".venv-old\Scripts\python.exe" }
    $rc = Run $tmpPy @("-c", "from huggingface_hub import snapshot_download as s; print(s('google/timesfm-1.0-200m-pytorch'))")
    if ($rc -ne 0 -or -not (Weights-OnE)) { Fail "timesfm-weights-to-E" }
}
$ck = Get-ChildItem "$hfDst\snapshots" -Recurse -Filter "torch_model.ckpt" | Select-Object -First 1
Log ("TimesFM weights on E: {0} ({1:N0} MB)" -f $ck.FullName, ($ck.Length / 1MB))
if (Test-Path $hfSrc) {
    Log "TimesFM weights: removing the C: copy $hfSrc"
    Remove-Item $hfSrc -Recurse -Force -ErrorAction SilentlyContinue
    if (Test-Path $hfSrc) { Log "  could not fully remove $hfSrc" }
}

# 3. Rebuild .venv on a Python installed under E:\DevCache\uv-python
$uv = Join-Path $repo ".tools\Scripts\uv.exe"
if (-not (Test-Path $uv)) { Fail "uv-missing" }
$venv = Join-Path $repo ".venv"
$old = Join-Path $repo ".venv-old"
$cfg = Join-Path $venv "pyvenv.cfg"
$home_ = if (Test-Path $cfg) { (Get-Content $cfg | Where-Object { $_ -match "^home\s*=" }) -replace "^home\s*=\s*", "" } else { "" }
Log ".venv base interpreter: $home_"
if ($home_ -notmatch "^E:") {
    if (Test-Path $old) { Remove-Item $old -Recurse -Force }
    if (Test-Path $venv) { Rename-Item $venv ".venv-old" }
    $rc = Run $uv @("venv", $venv, "--python", "3.11", "--seed")
    if ($rc -ne 0) { if (Test-Path $old) { Rename-Item $old ".venv" }; Fail "uv-venv" }
    $py = Join-Path $venv "Scripts\python.exe"
    $rc = Run $uv @("pip", "install", "-p", $py, "torch", "--index-url", "https://download.pytorch.org/whl/cu128")
    if ($rc -ne 0) { Fail "torch-install" }
    $rc = Run $uv @("pip", "install", "-p", $py, "-e", "$repo\bench[timesfm,dev,stream]", "-e", "$repo\model-server[dev]")
    if ($rc -ne 0) { Fail "deps-install" }
    $rc = Run $py @("-c", "import sys, torch, timesfm.timesfm_torch, confluent_kafka, calm_model_server, calm_bench; print('base', sys.base_prefix); print('torch', torch.__version__, 'cuda', torch.cuda.is_available())")
    if ($rc -ne 0) { Fail "verify-new-venv" }
    $newHome = (Get-Content $cfg | Where-Object { $_ -match "^home\s*=" }) -replace "^home\s*=\s*", ""
    Log "new .venv base interpreter: $newHome"
    if ($newHome -notmatch "^E:") { Fail "new-venv-not-on-E" }
    if (Test-Path $old) { Log "removing old .venv ($(Gb $old))"; Remove-Item $old -Recurse -Force }
} else {
    Log ".venv already runs on a Python under E:"
}

# 4. The Python 3.11 runtime uv installed on C: for the old .venv (only if no uv tools use it)
$uvPy = "$env:APPDATA\uv\python"
$tools = "$env:APPDATA\uv\tools"
$hasTools = (Test-Path $tools) -and (Get-ChildItem $tools -ErrorAction SilentlyContinue)
if ((Test-Path $uvPy) -and -not $hasTools) {
    Get-ChildItem $uvPy -Directory -ErrorAction SilentlyContinue | Where-Object { $_.Name -like "cpython-3.11*" } | ForEach-Object {
        Log "removing old uv Python on C: $($_.FullName) ($(Gb $_.FullName))"
        Remove-Item $_.FullName -Recurse -Force -ErrorAction SilentlyContinue
    }
} elseif ($hasTools) { Log "kept $uvPy (uv tools in $tools may use it)" }

Log "C: free after: $(CFree)"
Log "E:\DevCache now holds: uv $(Gb $env:UV_CACHE_DIR), uv-python $(Gb $env:UV_PYTHON_INSTALL_DIR), huggingface $(Gb $env:HF_HOME)"
Set-Content -Path $status -Value "DONE $(Get-Date -Format s)" -Encoding UTF8
