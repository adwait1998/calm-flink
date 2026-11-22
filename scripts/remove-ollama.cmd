@echo off
rem Uninstall Ollama and its leftovers on C: (models on E: are kept) -> runs\logs\remove-ollama.log
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0remove-ollama.ps1" %*
