@echo off
rem Phase 2 plumbing check without an API key: the judge runs a free heuristic stand-in
rem (KEEP if the level after the point moved by more than 2 standard deviations). Not a result.
rem Log: runs\logs\phase2-dryrun-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Judge -JudgeLlm heuristic -Portion train -Set WSD_94 -LogName phase2-dryrun
echo.
echo Finished. Log: %cd%\runs\logs\phase2-dryrun-latest.log
pause
