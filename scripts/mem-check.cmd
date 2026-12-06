@echo off
rem Read-only: memory, page file, paging rate, top processes by memory -> runs\logs\mem-check.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0mem-check.ps1"
