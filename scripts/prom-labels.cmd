@echo off
rem Read-only: label values Prometheus holds for the dashboard metrics -> runs\logs\prom-labels.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0prom-labels.ps1"
