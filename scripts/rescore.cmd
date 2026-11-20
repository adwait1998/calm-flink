@echo off
rem Re-score the last TaskManager-kill run from Kafka (no replay, no job). Needs the stack up.
rem Log: runs\logs\rescore-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0rescore.ps1" %*
