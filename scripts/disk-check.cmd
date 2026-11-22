@echo off
rem Read-only: free space on C: and E: and the biggest C: folders -> runs\logs\disk-check.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0disk-check.ps1" %*
