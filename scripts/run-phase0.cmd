@echo off
rem Double-click to run Phase 0 unattended: finds conda, creates/updates the `calm` env
rem (first run only), then runs `python -m calm_bench phase0`.
rem Everything is logged to runs\logs\phase0-latest.log; status in runs\logs\phase0-status.txt.
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run-phase0-logged.ps1" %*
echo.
echo Finished. Log: %cd%\runs\logs\phase0-latest.log
pause
