@echo off
rem Stop everything: run scripts, replay, worker, model server, Flink jobs, containers -> runs\logs\pause-all.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0pause-all.ps1"
