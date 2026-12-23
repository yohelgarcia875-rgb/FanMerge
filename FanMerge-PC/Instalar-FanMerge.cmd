@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title Instalar FanMerge
if not exist "%~dp0runtime\node.exe" goto missing
"%~dp0runtime\node.exe" "%~dp0packaging\windows.mjs" install
if errorlevel 1 goto failed
exit /b 0
:missing
echo Extrae TODO el contenido del ZIP antes de instalar FanMerge.
:failed
echo.
echo La instalacion no se ha completado. Tus datos se conservan.
pause
exit /b 1
