@echo off
rem Move this project's caches off C: to E:\DevCache and rebuild .venv on a Python that lives on E:.
rem Log: runs\logs\move-to-e.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0move-to-e.ps1"
echo.
echo Finished. Log: %cd%\runs\logs\move-to-e.log
pause
