@echo off
rem Read-only: judge spend per run and per model (needs the judge container up) -> runs\logs\judge-spend.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0judge-spend.ps1" %*
