# Unattended Phase 0 for Windows. Launched by run-phase0.cmd (double-click).
# 1. Python 3.11 env: the `calm` conda env if conda exists, else a repo-local .venv built
#    with uv (uv lives in a throwaway .tools venv; uv fetches a standalone CPython 3.11)
# 2. install CUDA PyTorch + calm_bench[timesfm,dev] if needed   3. python -m calm_bench phase0
# Log:    runs\logs\phase0-latest.log
# Status: runs\logs\phase0-status.txt  (RUNNING / FAILED <step> / DONE rc=<n>)
param(
    [string]$EnvName = "calm",
    [string]$Cuda = "cu128",
    [string]$Set = "core"
)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"   # caches and temp files on E:
$logDir = Join-Path $repo "runs\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir "phase0-latest.log"
$status = Join-Path $logDir "phase0-status.txt"
Set-Content -Path $log -Value "" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8

function Log([string]$msg) {
    $line = "[$(Get-Date -Format HH:mm:ss)] $msg"
    Write-Host $line
    Add-Content -Path $log -Value $line -Encoding UTF8
}
function Run([string]$exe, [string[]]$argv) {
    Log ("> " + $exe + " " + ($argv -join " "))
    & $exe @argv 2>&1 | ForEach-Object {
        $s = "$_"
        Write-Host $s
        Add-Content -Path $log -Value $s -Encoding UTF8
    }
    return $LASTEXITCODE
}
function Fail([string]$step) {
    Log "FAILED: $step"
    Set-Content -Path $status -Value "FAILED $step $(Get-Date -Format s)" -Encoding UTF8
    exit 1
}
function Find-Conda {
    $c = Get-Command conda -ErrorAction SilentlyContinue
    if ($c) { return $c.Source }
    $bases = @()
    $envFile = Join-Path $env:USERPROFILE ".conda\environments.txt"
    if (Test-Path $envFile) { $bases += Get-Content $envFile }
    $bases += @("$env:USERPROFILE\anaconda3", "$env:USERPROFILE\miniconda3",
                "$env:ProgramData\anaconda3", "$env:ProgramData\miniconda3",
                "$env:LOCALAPPDATA\anaconda3", "$env:LOCALAPPDATA\miniconda3",
                "C:\anaconda3", "C:\miniconda3", "E:\anaconda3", "E:\miniconda3")
    # Anaconda/Miniconda register their install dir under Software\Python\ContinuumAnalytics.
    foreach ($hive in @("HKCU:", "HKLM:", "HKLM:\Software\WOW6432Node")) {
        $root = if ($hive -like "*WOW6432Node") { "$hive\Python\ContinuumAnalytics" } else { "$hive\Software\Python\ContinuumAnalytics" }
        if (Test-Path $root) {
            Get-ChildItem $root -ErrorAction SilentlyContinue | ForEach-Object {
                $ip = Join-Path $_.PSPath "InstallPath"
                if (Test-Path $ip) { $bases += (Get-ItemProperty $ip -ErrorAction SilentlyContinue)."(default)" }
            }
        }
    }
    foreach ($d in @("C:", "D:", "E:")) {
        if (Test-Path "$d\") {
            Get-ChildItem "$d\" -Directory -ErrorAction SilentlyContinue |
                Where-Object { $_.Name -match "conda|anaconda|miniforge|mambaforge" } |
                ForEach-Object { $bases += $_.FullName }
        }
    }
    foreach ($b in $bases) {
        if (-not $b) { continue }
        foreach ($rel in @("condabin\conda.bat", "Scripts\conda.exe", "Library\bin\conda.bat")) {
            $p = Join-Path $b.Trim() $rel
            if (Test-Path $p) { return $p }
        }
    }
    return $null
}
function Log-PythonInventory {
    Log "--- python inventory (conda not found) ---"
    $envFile = Join-Path $env:USERPROFILE ".conda\environments.txt"
    if (Test-Path $envFile) { Log "environments.txt:"; Get-Content $envFile | ForEach-Object { Log "  $_" } } else { Log "no $envFile" }
    foreach ($root in @("HKCU:\Software\Python", "HKLM:\Software\Python")) {
        if (Test-Path $root) {
            Get-ChildItem $root -Recurse -ErrorAction SilentlyContinue | Where-Object { $_.PSChildName -eq "InstallPath" } |
                ForEach-Object { Log ("registry: " + $_.Name + " = " + (Get-ItemProperty $_.PSPath)."(default)") }
        }
    }
    foreach ($cmd in @("py", "python", "python3", "uv", "conda", "mamba")) {
        $c = Get-Command $cmd -All -ErrorAction SilentlyContinue
        foreach ($x in $c) { Log "on PATH: $cmd -> $($x.Source)" }
    }
    if (Get-Command py -ErrorAction SilentlyContinue) { Run "py" @("-0p") | Out-Null }
    foreach ($d in @("$env:USERPROFILE", "$env:LOCALAPPDATA\Programs\Python", "C:\", "D:\")) {
        if (Test-Path $d) {
            Get-ChildItem $d -Directory -ErrorAction SilentlyContinue |
                Where-Object { $_.Name -match "python|conda|forge" } | ForEach-Object { Log "dir: $($_.FullName)" }
        }
    }
}
function Find-Env([string]$conda, [string]$name) {
    $json = & $conda env list --json 2>$null | Out-String
    try { $envs = ($json | ConvertFrom-Json).envs } catch { return $null }
    return $envs | Where-Object { (Split-Path $_ -Leaf) -eq $name } | Select-Object -First 1
}

Log "repo: $repo"
$env:PYTHONUNBUFFERED = "1"
$env:PYTHONUTF8 = "1"
$env:PIP_PROGRESS_BAR = "off"
$env:PIP_DISABLE_PIP_VERSION_CHECK = "1"
$env:HF_HUB_DISABLE_PROGRESS_BARS = "1"
$env:UV_NO_PROGRESS = "1"
$uv = $null

$conda = Find-Conda
if ($conda) {
    Log "conda: $conda"
    $envDir = Find-Env $conda $EnvName
    if (-not $envDir) {
        $rc = Run $conda @("create", "-n", $EnvName, "-y", "--override-channels", "-c", "conda-forge", "python=3.11")
        if ($rc -ne 0) { Fail "conda-create" }
        $envDir = Find-Env $conda $EnvName
    }
    if (-not $envDir) { Fail "env-not-found-after-create" }
    # What `conda activate` does, minus the shell hook.
    $env:PATH = (@($envDir, "$envDir\Library\mingw-w64\bin", "$envDir\Library\usr\bin",
                   "$envDir\Library\bin", "$envDir\Scripts", "$envDir\bin") -join ";") + ";" + $env:PATH
    $env:CONDA_PREFIX = $envDir
    $py = Join-Path $envDir "python.exe"
} else {
    Log-PythonInventory
    Log "conda not found; using uv + repo-local .venv (Python 3.11)"
    $tools = Join-Path $repo ".tools"
    $toolsPy = Join-Path $tools "Scripts\python.exe"
    $uv = Join-Path $tools "Scripts\uv.exe"
    if (-not (Test-Path $uv)) {
        if (-not (Test-Path $toolsPy)) {
            if (Get-Command py -ErrorAction SilentlyContinue) { $rc = Run "py" @("-3", "-m", "venv", $tools) }
            else { $rc = Run "python" @("-m", "venv", $tools) }
            if ($rc -ne 0) { Fail "tools-venv" }
        }
        $rc = Run $toolsPy @("-m", "pip", "install", "uv")
        if ($rc -ne 0) { Fail "uv-install" }
    }
    $venv = Join-Path $repo ".venv"
    $py = Join-Path $venv "Scripts\python.exe"
    if (-not (Test-Path $py)) {
        $rc = Run $uv @("venv", $venv, "--python", "3.11", "--seed")
        if ($rc -ne 0) { Fail "uv-venv" }
    }
    $env:VIRTUAL_ENV = $venv
    $env:PATH = "$venv\Scripts;" + $env:PATH
}
Log "python: $py"
if (-not (Test-Path $py)) { Fail "python-missing" }

Run $py @("--version") | Out-Null
Run "nvidia-smi" @("--query-gpu=name,driver_version,memory.total", "--format=csv") | Out-Null

# 0 = a CUDA build of torch is installed (usable or not: an old driver only means CPU fallback),
# 3 = CPU-only build, anything else = no torch.
& $py -c "import torch, sys; sys.exit(0 if torch.version.cuda else 3)" 2>$null
$torchState = $LASTEXITCODE
if ($torchState -ne 0) {
    if ($uv) {
        $a = @("pip", "install", "-p", $py, "torch", "--index-url", "https://download.pytorch.org/whl/$Cuda")
        if ($torchState -eq 3) { $a += @("--reinstall-package", "torch") }
        $rc = Run $uv $a
    } else {
        $a = @("-m", "pip", "install", "torch", "--index-url", "https://download.pytorch.org/whl/$Cuda")
        if ($torchState -eq 3) { $a += "--force-reinstall" }
        $rc = Run $py $a
    }
    if ($rc -ne 0) { Fail "torch-install" }
}
& $py -c "import calm_bench, timesfm.timesfm_torch" 2>$null
if ($LASTEXITCODE -ne 0) {
    if ($uv) { $rc = Run $uv @("pip", "install", "-p", $py, "-e", "$repo\bench[timesfm,dev]") }
    else { $rc = Run $py @("-m", "pip", "install", "-e", "$repo\bench[timesfm,dev]") }
    if ($rc -ne 0) { Fail "bench-install" }
}
Run $py @("-c", "import torch, importlib.metadata as m; print('torch', torch.__version__, '| timesfm', m.version('timesfm'), '| cuda', torch.cuda.is_available(), '|', torch.cuda.get_device_name(0) if torch.cuda.is_available() else 'cpu')") | Out-Null

& $py -c "import torch, sys; sys.exit(0 if torch.cuda.is_available() else 1)" 2>$null
if ($LASTEXITCODE -eq 0) { $env:CALM_DEVICE = "cuda" } else { $env:CALM_DEVICE = "cpu"; Log "WARNING: no CUDA, running on CPU" }
Log "CALM_DEVICE=$env:CALM_DEVICE"

$rc = Run $py @("-m", "calm_bench", "phase0", "--set", $Set)
Log "phase0 exit code: $rc"
Set-Content -Path $status -Value "DONE rc=$rc $(Get-Date -Format s)" -Encoding UTF8
exit $rc
