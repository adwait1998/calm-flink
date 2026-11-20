@echo off
rem qwen3:4b alone on the GPU (TimesFM on the CPU), 2K context: is it fast enough for Phase 2?
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0judge-bakeoff.ps1" -Models qwen3:4b -ModelServerDevice cpu -NumCtx 2048
