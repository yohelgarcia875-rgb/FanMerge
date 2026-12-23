@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title FanMerge 0.8.20 - Lector de WebNovel
set "reader=%LOCALAPPDATA%\FanMerge\app\Lector-WebNovel"
if not exist "%reader%\manifest.json" (
 echo Primero ejecuta Instalar-FanMerge.cmd desde el ZIP extraido.
 pause
 exit /b 1
)
echo En el navegador, activa el modo de desarrollador.
echo Si ya tienes el lector, pulsa Recargar y comprueba que diga 0.8.20.
echo Si es la primera vez o sigue la version antigua, carga esta carpeta:
echo "%reader%"
echo.
echo Cierra y abre la ventana de FanMerge al terminar.
echo Al pegar el enlace veras "Lector 0.8.20 listo".
echo.
set "browser="
for %%B in ("%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe" "%ProgramFiles%\Microsoft\Edge\Application\msedge.exe" "%LOCALAPPDATA%\Microsoft\Edge\Application\msedge.exe") do if not defined browser if exist "%%~B" set "browser=%%~B"
if defined browser (
 echo Si no ves las extensiones, escribe edge://extensions en Edge.
 start "" "%browser%" "edge://extensions/"
 goto showfolder
)
echo Abre chrome://extensions en Chrome.
if exist "%ProgramFiles%\Google\Chrome\Application\chrome.exe" start "" "%ProgramFiles%\Google\Chrome\Application\chrome.exe" "chrome://extensions/"
:showfolder
start "" "%SystemRoot%\explorer.exe" /select,"%reader%"
pause
endlocal
