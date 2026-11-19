@echo off
rem Stop the Phase 1 containers (data in the Flink checkpoint volume is kept).
cd /d "%~dp0.."
docker compose down
pause
