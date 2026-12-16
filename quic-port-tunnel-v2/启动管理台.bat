@echo off
setlocal
cd /d "%~dp0"
title Ops Admin Panel
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\start-ops.ps1" %*
if errorlevel 1 (
    echo.
    echo Failed to start the admin panel. See the messages above.
    pause
)
endlocal
