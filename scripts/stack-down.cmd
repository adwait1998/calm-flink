@echo off
rem Stop every container of the stack, judge and tools included (volumes are kept) -> runs\logs\stack-down.log
cd /d "%~dp0.."
echo stack-down %date% %time% > runs\logs\stack-down.log
docker compose --profile judge --profile tools down >> runs\logs\stack-down.log 2>&1
echo done rc=%errorlevel% >> runs\logs\stack-down.log
