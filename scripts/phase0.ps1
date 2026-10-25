# Phase 0 on Windows: download TSB-UAD v2, check the paper's series, select, run the
# static TimesFM baseline on the 21 series with published numbers, compare with the paper.
# Run from anywhere inside the repo, in the `calm` conda env (see README).
param(
    [string]$Set = "core",
    [string]$Device = "cuda",
    [switch]$AllowMissing
)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$env:CALM_DEVICE = $Device
$env:PYTHONUTF8 = "1"

python -c "import torch, timesfm; print('torch', torch.__version__, '| cuda', torch.cuda.is_available())"
if ($LASTEXITCODE -ne 0) { throw "Python env not ready: see README 'Phase 0 quickstart'." }

$cliArgs = @("-m", "calm_bench", "phase0", "--set", $Set)
if ($AllowMissing) { $cliArgs += "--allow-missing" }
python @cliArgs
exit $LASTEXITCODE
