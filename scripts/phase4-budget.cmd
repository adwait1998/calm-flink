@echo off
rem Phase 4 budget: static-model flags on every training portion -> runs\phase4\budget.md (log runs\logs\phase4-budget.log)
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase4-budget.ps1" %*
