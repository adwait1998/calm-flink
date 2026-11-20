@echo off
rem Plots of 20 sampled verdicts from the last Phase 2 run, for the hand check (docs/judge-spotcheck.md).
rem Output: runs\phase2\<run>\spotcheck\   Log: runs\logs\judge-spotcheck.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0judge-spotcheck.ps1" %*
