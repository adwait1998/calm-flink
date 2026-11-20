@echo off
rem Read-only: Ollama install, models, model folder, GPU memory -> runs\logs\ollama-info.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0ollama-info.ps1"
