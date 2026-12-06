@echo off
rem A fixed 16 GB page file on C: (none elsewhere), so it never has to grow mid-run. Windows asks
rem for administrator rights. Applies after a restart. Log: runs\logs\set-pagefile.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0set-pagefile.ps1" -Drive C -SizeMB 16384
