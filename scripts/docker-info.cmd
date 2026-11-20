@echo off
rem Read-only: Docker Desktop settings keys related to disk location, and where its disks are.
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0docker-info.ps1"
