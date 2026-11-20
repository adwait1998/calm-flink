# Read-only: Ollama install, models (through its API, which does not start anything), where they
# live, GPU memory. Writes runs\logs\ollama-info.log. Launched by ollama-info.cmd.
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "runs\logs\ollama-info.log"
Set-Content -Path $log -Value "ollama-info $(Get-Date -Format s)" -Encoding UTF8
function Log([string]$m) { Add-Content -Path $log -Value $m -Encoding UTF8 }
$exe = (Get-Command ollama.exe -ErrorAction SilentlyContinue).Source
if (-not $exe) { $exe = "$env:LOCALAPPDATA\Programs\Ollama\ollama.exe" }
Log "=== ollama.exe: $exe (exists: $(Test-Path $exe))"
foreach ($n in @("OLLAMA_MODELS", "OLLAMA_HOST", "OLLAMA_NUM_PARALLEL", "OLLAMA_MAX_LOADED_MODELS", "OLLAMA_KEEP_ALIVE", "OLLAMA_FLASH_ATTENTION")) {
    $v = [Environment]::GetEnvironmentVariable($n, "User"); if ($v) { Log "  [User] $n = $v" }
}
Log "=== processes"
Get-Process | Where-Object { $_.ProcessName -match "(?i)ollama" } | ForEach-Object { Log "  $($_.Id) $($_.ProcessName) $([math]::Round($_.WorkingSet64/1MB)) MB" }
Log "=== API http://127.0.0.1:11434"
try { Log ("  version: " + (Invoke-WebRequest -UseBasicParsing http://127.0.0.1:11434/api/version -TimeoutSec 5).Content) } catch { Log "  not reachable: $_" }
try {
    (Invoke-RestMethod http://127.0.0.1:11434/api/tags -TimeoutSec 5).models | ForEach-Object {
        Log ("  model {0}  {1:N2} GB  family={2} params={3} quant={4}" -f $_.name, ($_.size / 1GB), $_.details.family, $_.details.parameter_size, $_.details.quantization_level)
    }
} catch { Log "  tags failed: $_" }
try { (Invoke-RestMethod http://127.0.0.1:11434/api/ps -TimeoutSec 5).models | ForEach-Object { Log ("  loaded {0}  vram {1:N2} GB" -f $_.name, ($_.size_vram / 1GB)) } } catch { }
Log "=== nvidia-smi"
& nvidia-smi --query-gpu=name,memory.total,memory.used,memory.free --format=csv 2>&1 | ForEach-Object { Log "  $_" }
Log ("C: free {0:N1} GB  E: free {1:N1} GB" -f ((Get-PSDrive C).Free / 1GB), ((Get-PSDrive E).Free / 1GB))
Log "done"
