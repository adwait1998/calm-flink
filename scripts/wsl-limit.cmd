@echo off
rem Cap Docker Desktop's Linux VM at 6 GB, swap file on E:, and restart WSL (no admin). Log: runs\logs\wsl-limit.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0wsl-limit.ps1" %*
