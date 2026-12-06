@echo off
rem Read-only: what grew on C: recently -> runs\logs\c-growth.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0c-growth.ps1"
