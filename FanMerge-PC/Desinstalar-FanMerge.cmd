@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title Desinstalar FanMerge
if not exist "%~dp0runtime\node.exe" goto missing
"%~dp0runtime\node.exe" "%~dp0packaging\windows.mjs" uninstall-prepare
if errorlevel 2 exit /b 0
if errorlevel 1 goto failed
set "FANMERGE_UNINSTALL_TARGET=%LOCALAPPDATA%\FanMerge\app"
cd /d "%TEMP%"
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -Command "$ErrorActionPreference='Stop'; try { $app=$env:FANMERGE_UNINSTALL_TARGET; $manifest=Get-Content -LiteralPath (Join-Path $app 'package-manifest.json') -Raw | ConvertFrom-Json; if ($manifest.appId -ne 'FanMergeDesktop') { throw 'La carpeta no corresponde a una instalacion de FanMerge.' }; $shell=New-Object -ComObject WScript.Shell; $desktop=[Environment]::GetFolderPath('Desktop'); $menu=Join-Path ([Environment]::GetFolderPath('Programs')) 'FanMerge'; $links=@((Join-Path $desktop 'FanMerge.lnk'),(Join-Path $menu 'FanMerge.lnk'),(Join-Path $menu 'Cerrar FanMerge.lnk'),(Join-Path $menu 'Desinstalar FanMerge.lnk'),(Join-Path $menu 'Guia de FanMerge.lnk')); $owned=@(); foreach ($link in $links) { if (Test-Path -LiteralPath $link) { $shortcut=$shell.CreateShortcut($link); if ($shortcut.TargetPath.StartsWith($app+'\',[StringComparison]::OrdinalIgnoreCase)) { $owned+=$link } } }; Remove-Item -LiteralPath $app -Recurse -Force; foreach ($link in $owned) { Remove-Item -LiteralPath $link -Force }; if ((Test-Path -LiteralPath $menu) -and @(Get-ChildItem -LiteralPath $menu -Force).Count -eq 0) { Remove-Item -LiteralPath $menu }; Write-Host 'FanMerge se ha desinstalado.'; Write-Host ('Tus libros y datos se conservan en '+(Join-Path $env:LOCALAPPDATA 'FanMerge\data')); [void](Read-Host 'Pulsa Intro para cerrar') } catch { Write-Host ('No se pudo completar la desinstalacion: '+$_.Exception.Message); Write-Host 'Tus datos se conservan. Cierra FanMerge y vuelve a intentarlo.'; [void](Read-Host 'Pulsa Intro para cerrar'); exit 1 }" & exit /b
:missing
echo Falta el motor. Vuelve a extraer el ZIP de FanMerge.
:failed
echo.
pause
exit /b 1
