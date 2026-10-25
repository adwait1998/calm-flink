# One-time setup of the `calm` conda env for Phase 0 on Windows.
# Usage (Anaconda Prompt or a PowerShell where `conda` works):
#   .\scripts\setup-env.ps1              # CUDA 12.8 wheels (RTX 20- to 50-series, recent driver)
#   .\scripts\setup-env.ps1 -Cuda cu126  # older driver: pick cuXXX <= nvidia-smi's "CUDA Version"
param(
    [string]$Env = "calm",
    [string]$Cuda = "cu128"
)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot

if (-not (Get-Command conda -ErrorAction SilentlyContinue)) {
    throw "conda not found. Open an Anaconda Prompt, or run 'conda init powershell' and restart PowerShell."
}
& nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv
if ($LASTEXITCODE -ne 0) { Write-Warning "nvidia-smi failed: no NVIDIA driver visible. Phase 0 will run on CPU." }

$envs = conda env list | Out-String
if ($envs -notmatch "(?m)^$Env\s") {
    conda create -n $Env python=3.11 -y
}
conda run --no-capture-output -n $Env python -m pip install --upgrade pip
conda run --no-capture-output -n $Env python -m pip install torch --index-url "https://download.pytorch.org/whl/$Cuda"
conda run --no-capture-output -n $Env python -m pip install -e "$repo\bench[timesfm,dev]"
conda run --no-capture-output -n $Env python -c "import torch, importlib.metadata as m; print('torch', torch.__version__, '| timesfm', m.version('timesfm'), '| cuda', torch.cuda.is_available(), '|', torch.cuda.get_device_name(0) if torch.cuda.is_available() else 'cpu')"
Write-Host "`nDone. Next:  conda activate $Env ; .\scripts\phase0.ps1"
