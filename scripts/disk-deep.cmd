@echo off
rem Read-only: recycle bin, big recent files and folder sizes on C: -> runs\logs\disk-deep.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0disk-deep.ps1" %*
