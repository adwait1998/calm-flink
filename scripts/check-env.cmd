@echo off
rem Read-only environment check for Phase 1 (Docker, WSL, Java, RAM, disk). Changes nothing.
rem Writes runs\logs\env-check.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0check-env.ps1"
echo.
echo Finished. Log: %cd%\runs\logs\env-check.log
pause
