@echo off
rem Phase 2 acceptance (docs/IMPLEMENTATION_PLAN.md section 6) on WSD_94's first 80%, static model:
rem   run 1: the judge's golden cases, then every flagged point judged by Claude -> calm.verdicts
rem   run 2: the same stream again; every verdict must come from the judge's cache (no LLM calls)
rem Needs ANTHROPIC_API_KEY in .env (see .env.example). Spend is capped at CALM_JUDGE_MAX_USD per run.
rem Logs: runs\logs\phase2-run1-latest.log and runs\logs\phase2-run2-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Judge -Portion train -Set WSD_94 -LogName phase2-run1
if errorlevel 1 (
    echo Run 1 failed: see runs\logs\phase2-run1-latest.log. Run 2 skipped.
    goto :done
)
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Judge -Portion train -Set WSD_94 -LogName phase2-run2 -SkipBuild -SkipGolden
:done
echo.
echo Finished. Logs: %cd%\runs\logs\phase2-run1-latest.log and phase2-run2-latest.log
pause
