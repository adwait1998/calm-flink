@echo off
rem Read-only snapshot of the Phase 1 stack: Flink jobs, containers, recent logs, processes.
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0diag.ps1"
