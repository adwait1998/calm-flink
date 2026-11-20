# Build + test flink/ with Maven inside maven:3.9-eclipse-temurin-17. Launched by build-flink.cmd.
param([switch]$SkipTests)
$ErrorActionPreference = "Continue"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
. "$PSScriptRoot\env.ps1"   # caches and temp files on E:
$logDir = Join-Path $repo "runs\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir "build-flink.log"
$status = Join-Path $logDir "build-flink-status.txt"
Set-Content -Path $log -Value "build $(Get-Date -Format s)" -Encoding UTF8
Set-Content -Path $status -Value "RUNNING $(Get-Date -Format s)" -Encoding UTF8
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dd = "$env:ProgramFiles\Docker\Docker\resources\bin"
    if (Test-Path $dd) { $env:PATH = "$dd;" + $env:PATH }
}
New-Item -ItemType Directory -Force -Path (Join-Path $repo ".m2") | Out-Null
$goal = if ($SkipTests) { @("-B", "-ntp", "-DskipTests", "package") } else { @("-B", "-ntp", "verify") }
$argv = @("run", "--rm", "-v", "${repo}\flink:/src", "-v", "${repo}\.m2:/root/.m2", "-w", "/src",
          "maven:3.9-eclipse-temurin-17", "mvn") + $goal
Add-Content -Path $log -Value ("> docker " + ($argv -join " ")) -Encoding UTF8
& docker @argv 2>&1 | ForEach-Object {
    $s = "$_"
    Write-Host $s
    Add-Content -Path $log -Value $s -Encoding UTF8
}
$rc = $LASTEXITCODE
if ($rc -eq 0) {
    . "$PSScriptRoot\flink-hash.ps1"
    # hash taken after the build: an edit during the build makes the next run rebuild
    Set-Content -Path (Join-Path $repo "flink\target\source.sha256") -Value (Get-FlinkSourceHash $repo) -Encoding ASCII
}
Set-Content -Path $status -Value "DONE rc=$rc $(Get-Date -Format s)" -Encoding UTF8
exit $rc
