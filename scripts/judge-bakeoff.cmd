@echo off
rem Compare the local Ollama models as the CALM judge (golden + harder synthetic cases, latency)
rem with TimesFM loaded on the same GPU. Log: runs\logs\judge-bakeoff.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0judge-bakeoff.ps1" %*
