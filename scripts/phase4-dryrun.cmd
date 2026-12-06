@echo off
rem Phase 4 dry run: the benchmark loop on its two smallest series only (about 20 minutes, a few cents).
rem Their results count: the full run (phase4.cmd) skips them. Log: runs\logs\phase4-latest.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0phase4.ps1" -Only "processed_test_machine-3-7_col_16,KPI-e0747cad-8dc8-38a9-a9ab-855b61f5551d" %*
echo.
echo Finished. Progress: %cd%\runs\phase4\progress.md
pause
