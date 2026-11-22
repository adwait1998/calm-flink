@echo off
rem Grafana check + screenshot for the last Phase 3 run -> runs\logs\check-dashboard-latest.log, grafana-dashboard.png
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0check-dashboard.ps1" -FromStatus phase3-run -Height 2400
