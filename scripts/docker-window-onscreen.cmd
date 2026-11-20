@echo off
rem Move Docker Desktop's windows back onto the primary screen (they can be stranded on a
rem disconnected external monitor).
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0docker-window-onscreen.ps1"
