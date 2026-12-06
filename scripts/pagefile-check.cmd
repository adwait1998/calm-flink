@echo off
rem Read-only: where the page file is and why -> runs\logs\pagefile-check.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0pagefile-check.ps1"
