@echo off
rem Phase 3 probe: time and memory of one fine-tune cycle (CPU and GPU) -> runs\logs\finetune-probe.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0finetune-probe.ps1" %*
