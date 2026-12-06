@echo off
rem Phase 4 (docs/IMPLEMENTATION_PLAN.md section 8): the full benchmark, all 33 series of the extended set,
rem one Phase 3 run each at full replay speed, smallest first. About 12-14 hours: keep the laptop plugged in
rem with the lid open. Stops at $25 of judge spend in total. Run it again to resume: finished series are
rem skipped. Needs ANTHROPIC_API_KEY in .env. Log: runs\logs\phase4-latest.log; table: runs\phase4\progress.md
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase4.ps1" %*
echo.
echo Finished. Progress: %cd%\runs\phase4\progress.md
pause
