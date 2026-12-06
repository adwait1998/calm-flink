@echo off
rem Phase 4 report: RESULTS.md (repo root) and docs\fig5_ours.png, docs\phase4-delta.png from every
rem finished series. Safe to run while the benchmark is going. Log: runs\logs\phase4-report.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase4-report.ps1" %*
