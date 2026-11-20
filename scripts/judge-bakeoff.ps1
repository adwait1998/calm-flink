# Judge model bake-off: the golden cases plus harder synthetic ones, for each local Ollama model,
# with the TimesFM model server loaded on the same GPU (as in a real run). Launched by judge-bakeoff.cmd.
# Writes runs\logs\judge-bakeoff.log.
param([string[]]$Models = @("qwen3:4b", "gemma3:4b", "phi4-mini:latest", "qwen3:1.7b"),
      [string]$ModelServerDevice = "cuda",   # cuda | cpu | none: what shares the GPU with the judge model
      [int]$NumCtx = 4096, [int]$Concurrency = 1)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\judge-bakeoff.log"
$status = Join-Path $repo "runs\logs\judge-bakeoff-status.txt"
Set-Content -Path $log -Value "judge-bakeoff $(Get-Date -Format s)" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { $l = "[$(Get-Date -Format HH:mm:ss)] $m"; Write-Host $l; Add-Content -Path $log -Value $l -Encoding UTF8 }

function Ensure-Ollama {
    # Ollama on the host (models in OLLAMA_MODELS, here E:\ollama-models). Started detached with
    # `ollama serve` if its API is down; bound to 127.0.0.1, reached from containers via host.docker.internal.
    try { $v = Invoke-RestMethod http://127.0.0.1:11434/api/version -TimeoutSec 3; Log "ollama $($v.version) already running"; return $true } catch { }
    $exe = (Get-Command ollama.exe -ErrorAction SilentlyContinue).Source
    if (-not $exe) { $exe = "$env:LOCALAPPDATA\Programs\Ollama\ollama.exe" }
    if (-not (Test-Path $exe)) { Log "ollama.exe not found"; return $false }
    if (-not $env:OLLAMA_MODELS) { $env:OLLAMA_MODELS = [Environment]::GetEnvironmentVariable("OLLAMA_MODELS", "User") }
    Log "starting $exe serve (models: $env:OLLAMA_MODELS)"
    Start-Process -FilePath $exe -ArgumentList "serve" -WindowStyle Hidden | Out-Null
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 2
        try { $v = Invoke-RestMethod http://127.0.0.1:11434/api/version -TimeoutSec 3; Log "ollama $($v.version) up"; return $true } catch { }
    }
    return $false
}

if (-not (Ensure-Ollama)) { Set-Content -Path $status -Value "FAILED ollama" -Encoding UTF8; exit 2 }
$have = (Invoke-RestMethod http://127.0.0.1:11434/api/tags).models.name
Log "installed models: $($have -join ', ')"

# TimesFM on the GPU first, so each model is measured with the VRAM a real run leaves it
$py = Join-Path $repo ".venv\Scripts\python.exe"
$ms = $null
Log "model server device: $ModelServerDevice   num_ctx: $NumCtx   concurrency: $Concurrency"
if ($ModelServerDevice -eq "none") { } else {
try { $null = Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8000/health -TimeoutSec 3; Log "model server already up" } catch {
    $env:CALM_HOST = "127.0.0.1"; $env:CALM_PORT = "8000"; $env:CALM_DEVICE = $ModelServerDevice; $env:PYTHONUTF8 = "1"
    $ms = Start-Process -FilePath $py -ArgumentList @("-m", "calm_model_server.app") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $repo "runs\logs\model-server.log") -RedirectStandardError (Join-Path $repo "runs\logs\model-server.err.log")
    for ($i = 0; $i -lt 60; $i++) { Start-Sleep -Seconds 3; try { $null = Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8000/health -TimeoutSec 3; break } catch { } }
    Log "model server started (TimesFM on $ModelServerDevice)"
}
}

& docker compose --profile judge build judge 2>&1 | Out-Null
foreach ($m in $Models) {
    if ($have -notcontains $m) { Log "skip $m (not installed)"; continue }
    Log "=== $m"
    & docker compose run --rm -e CALM_JUDGE_LLM=ollama -e CALM_JUDGE_OLLAMA_MODEL=$m -e CALM_JUDGE_OLLAMA_NUM_CTX=$NumCtx `
        -e CALM_JUDGE_CONCURRENCY=$Concurrency judge bakeoff 2>&1 |
        ForEach-Object { Add-Content -Path $log -Value "  $_" -Encoding UTF8 }
    try {
        (Invoke-RestMethod http://127.0.0.1:11434/api/ps).models | ForEach-Object {
            Log ("  loaded {0}: {1:N2} GB, {2:N0}% on GPU" -f $_.name, ($_.size / 1GB), (100 * $_.size_vram / [math]::Max(1, $_.size))) }
    } catch { }
    & nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader 2>&1 | ForEach-Object { Log "  gpu memory used/total: $_" }
    # unload, so the next model gets the same VRAM
    try { $null = Invoke-RestMethod -Method Post http://127.0.0.1:11434/api/generate -Body (@{ model = $m; keep_alive = 0 } | ConvertTo-Json) -ContentType "application/json" } catch { }
}
if ($ms) { Stop-Process -Id $ms.Id -Force -ErrorAction SilentlyContinue; Log "model server stopped" }
Set-Content -Path $status -Value "DONE $(Get-Date -Format s)" -Encoding UTF8
Log "done"
