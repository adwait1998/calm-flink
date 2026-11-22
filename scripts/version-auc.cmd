@echo off
rem Hold-out AUC of every model version of the last Phase 3 run -> runs\logs\version-auc.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0version-auc.ps1" %*
