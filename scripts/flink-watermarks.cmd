@echo off
rem Read-only: watermark of every Flink vertex -> runs\logs\flink-watermarks.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0flink-watermarks.ps1"
