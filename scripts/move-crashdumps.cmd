@echo off
rem Move python.exe crash dumps from C: to E:\DevCache\crashdumps (moves only). Log: runs\logs\move-crashdumps.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0move-crashdumps.ps1"
