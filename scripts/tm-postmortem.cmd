@echo off
rem Read-only: why did the TaskManager container stop? -> runs\logs\tm-postmortem.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0tm-postmortem.ps1"
