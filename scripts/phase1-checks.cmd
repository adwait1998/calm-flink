@echo off
rem Phase 1 robustness checks, one after the other:
rem   1) 1% late points  -> runs\logs\phase1-late-latest.log
rem   2) TaskManager killed mid-replay, job restores from checkpoint -> runs\logs\phase1-tmkill-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -LateFraction 0.01 -LogName phase1-late
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Speed 4000 -KillTaskManagerAt 12 -LogName phase1-tmkill -DumpMetrics
echo.
echo Finished. Logs: %cd%\runs\logs\phase1-late-latest.log and phase1-tmkill-latest.log
pause
