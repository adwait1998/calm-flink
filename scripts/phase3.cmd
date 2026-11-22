@echo off
rem Phase 3 acceptance (docs/IMPLEMENTATION_PLAN.md section 7) on WSD_94: replay the first 80% at 15 points/s
rem with the judge on; KEEP points close batches of 1,024 cleaned points; the worker fine-tunes TimesFM on the
rem CPU and publishes each version; the model server swaps it in mid-run. The worker is killed once while it
rem trains and restarted (the batch must be retrained once, not twice). Then the final model is scored on the
rem hold-out. Needs ANTHROPIC_API_KEY in .env. Log: runs\logs\phase3-run-latest.log; results in runs\phase3
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" -Finetune -Set WSD_94 -Speed 15 -KillWorkerAt 1 -LogName phase3-run %*
echo.
echo Finished. Log: %cd%\runs\logs\phase3-run-latest.log
pause
