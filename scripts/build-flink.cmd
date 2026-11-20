@echo off
rem Build + test the Flink job with Maven inside Docker (no JDK needed on Windows).
rem Log: runs\logs\build-flink.log   Status: runs\logs\build-flink-status.txt
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0build-flink.ps1" %*
echo.
echo Finished. Log: %cd%\runs\logs\build-flink.log
pause
