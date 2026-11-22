# Phase 3 design probe: one real fine-tune cycle per configuration (time, peak memory, val loss).
# Each configuration runs in its own process so peak memory is per configuration.
# -> runs\logs\finetune-probe.log (and runs\finetune-probe.jsonl)
param([string[]]$Configs = @("cpu/all", "cuda/all", "cuda/last:4"), [int]$N = 1024, [int]$End = 4096)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"
$log = Join-Path $repo "runs\logs\finetune-probe.log"
function Out-Log([string]$s) { Add-Content -Path $log -Value "[$(Get-Date -Format HH:mm:ss)] $s" -Encoding UTF8 }
function Free-C { [math]::Round((Get-PSDrive -Name C).Free / 1GB, 1) }
Set-Content -Path $log -Value "finetune-probe $(Get-Date -Format s)" -Encoding UTF8
$py = Join-Path $repo ".venv\Scripts\python.exe"
$uv = Join-Path $repo ".tools\Scripts\uv.exe"
Out-Log "C: free $(Free-C) GB"
& $py -c "import calm_finetune" 2>$null
if ($LASTEXITCODE -ne 0) {
    & $uv pip install -p $py -e "$repo\finetune-worker[dev,kafka]" 2>&1 | ForEach-Object { Out-Log "  $_" }
}
foreach ($c in $Configs) {
    $dev, $tr = $c -split "/", 2
    Out-Log "probe device=$dev trainable=$tr n=$N end=$End"
    & $py -m calm_finetune probe --device $dev --trainable $tr --n $N --end $End 2>&1 | ForEach-Object { Out-Log "  $_" }
    Out-Log "  rc=$LASTEXITCODE   C: free $(Free-C) GB"
}
Out-Log "done"
