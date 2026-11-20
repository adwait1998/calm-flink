@echo off
rem Stop a stuck Phase 1 run (the phase1.ps1 launcher and the model server it started) and
rem capture Docker Desktop's error log. Containers and data are not touched.
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0stop-phase1.ps1"
