@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title FanMerge
if not exist "%~dp0runtime\node.exe" goto missing
"%~dp0runtime\node.exe" "%~dp0packaging\windows.mjs" launch
if errorlevel 1 goto failed
exit /b 0
:missing
echo Falta el motor de FanMerge. Extrae TODO el ZIP antes de abrirlo.
:failed
echo.
echo Consulta GUIA-WINDOWS.txt para revisar la instalacion.
pause
exit /b 1
