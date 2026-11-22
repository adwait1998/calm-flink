@echo off
rem Re-send end of stream for the current Phase 3 run (unblocks a stalled run) -> runs\logs\kick-eos.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0kick-eos.ps1"
