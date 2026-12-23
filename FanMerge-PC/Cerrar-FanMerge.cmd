@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title Cerrar FanMerge
if not exist "%~dp0runtime\node.exe" goto missing
"%~dp0runtime\node.exe" "%~dp0packaging\windows.mjs" stop
if errorlevel 1 goto failed
exit /b 0
:missing
echo Falta el motor. Vuelve a extraer el ZIP de FanMerge.
:failed
echo.
pause
exit /b 1
