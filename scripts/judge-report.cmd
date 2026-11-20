@echo off
rem Read-only: re-run the Phase 2 judge report for the last run 1 and run 2 -> runs\logs\judge-report.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0judge-report.ps1" %*
