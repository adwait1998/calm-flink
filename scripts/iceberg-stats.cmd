@echo off
rem Read-only: flagged points per series in calm.scores (judge workload) -> runs\logs\iceberg-stats.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0iceberg-stats.ps1" %*
