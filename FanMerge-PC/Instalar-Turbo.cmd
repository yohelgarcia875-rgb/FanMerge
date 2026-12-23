@echo off
chcp 65001 >nul
setlocal EnableExtensions DisableDelayedExpansion
title FanMerge 0.8.20 - Instalar o reparar Turbo
set "PYTHONUTF8=1"
set "T=%LOCALAPPDATA%\FanMerge\turbo"
set "PY=%T%\venv\Scripts\python.exe"
echo FanMerge 0.8.20 - Instalacion o reparacion de Turbo
if not exist "%~dp0turbo.py" goto incomplete
if not exist "%PY%" goto create
"%PY%" -c "import sys,struct;sys.exit(0 if sys.version_info[:2]==(3,11) and struct.calcsize('P')==8 else 1)" >nul 2>&1
if not errorlevel 1 goto install
:create
py -3.11 -c "import sys,struct;sys.exit(0 if struct.calcsize('P')==8 else 1)" >nul 2>&1
if errorlevel 1 goto pythonfail
py -3.11 -m venv "%T%\venv"
if errorlevel 1 goto venvfail
:install
echo [1/2] Comprobando componentes de traduccion...
"%PY%" -m pip --disable-pip-version-check install "ctranslate2==4.9.1" "transformers==4.57.1" "tokenizers==0.22.2" sentencepiece sacremoses "torch>=2.6"
if errorlevel 1 goto pipfail
echo [2/2] Comprobando modelos. La primera descarga puede tardar varios minutos.
"%PY%" -u "%~dp0turbo.py" setup
if errorlevel 1 goto modelfail
echo Turbo listo. Abre Word en FanMerge y pulsa Buscar modelos instalados.
pause
exit /b 0
:incomplete
echo Falta turbo.py. Extrae todo el ZIP antes de instalar Turbo.
goto fail
:pythonfail
echo No se encontro Python 3.11 de 64 bits con el lanzador py.
goto fail
:venvfail
echo No se pudo crear el entorno de Turbo. Comprueba el espacio y los permisos.
goto fail
:pipfail
echo Fallo la instalacion de componentes. Consulta el mensaje de pip de arriba.
goto fail
:modelfail
echo Fallo la preparacion de algun modelo. El detalle aparece arriba.
echo Puedes ejecutar otra vez este instalador. Se reutilizaran los modelos verificados.
:fail
pause
exit /b 1
