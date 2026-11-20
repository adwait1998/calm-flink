# Dot-sourced by every launcher: keep all caches, downloads and temp files on E:.
$global:DevCache = "E:\DevCache"
foreach ($d in @("uv", "uv-python", "huggingface", "pip", "tmp", "torch", "cuda-cache")) {
    New-Item -ItemType Directory -Force -Path (Join-Path $DevCache $d) | Out-Null
}
$env:UV_CACHE_DIR = "$DevCache\uv"
$env:UV_PYTHON_INSTALL_DIR = "$DevCache\uv-python"
$env:HF_HOME = "$DevCache\huggingface"
$env:PIP_CACHE_DIR = "$DevCache\pip"
$env:TORCH_HOME = "$DevCache\torch"
$env:CUDA_CACHE_PATH = "$DevCache\cuda-cache"
$env:TMP = "$DevCache\tmp"
$env:TEMP = "$DevCache\tmp"
# UTF-8 everywhere: Python writes UTF-8 to pipes, and PowerShell decodes it as UTF-8
# (otherwise Windows code pages crash on characters like the Greek delta, or garble them in logs).
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { }
