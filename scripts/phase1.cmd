@echo off
rem Phase 1 end to end: build the Flink job, start the stack, run the model server,
rem replay series through Kafka + Flink, and compare the pipeline's AUC with Phase 0.
rem Log: runs\logs\phase1-latest.log   Status: runs\logs\phase1-status.txt
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase1.ps1" %*
echo.
echo Finished. Log: %cd%\runs\logs\phase1-latest.log
pause
