@echo off
rem Phase 1 recovery check: kill the TaskManager 12 s into a paced replay, bring it back, and
rem verify the job restores from its checkpoint and still reproduces Phase 0.
rem Log: runs\logs\phase1-tmkill-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Speed 4000 -KillTaskManagerAt 12 -LogName phase1-tmkill -DumpMetrics
echo.
echo Finished. Log: %cd%\runs\logs\phase1-tmkill-latest.log
pause
