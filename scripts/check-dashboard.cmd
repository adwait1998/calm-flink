@echo off
rem Check the Grafana dashboard against the last run and screenshot it. Needs the stack up.
rem Log: runs\logs\check-dashboard-latest.log   Screenshot: runs\logs\grafana-dashboard.png
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0check-dashboard.ps1" %*
