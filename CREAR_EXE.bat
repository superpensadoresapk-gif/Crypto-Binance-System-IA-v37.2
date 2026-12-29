@echo off
setlocal
cd /d "%~dp0"
title Crear Crypto Binance System IA.exe
set "APP=Crypto Binance System IA"
set "VENV=.venv-exe"
set "PY="

if not exist "crypto_binance.spec" (
  echo ERROR: faltan archivos del proyecto. Extrae primero el ZIP completo en una carpeta.
  goto fallo
)

echo [1/4] Buscando Python de 64 bits...
for %%V in (3.12 3.13 3.11) do if not defined PY (
  py -%%V -c "import sys; sys.exit(sys.maxsize < 2**32)" >nul 2>nul && set "PY=py -%%V"
)
if not defined PY (
  python -c "import sys; sys.exit(not ((3,11) <= sys.version_info[:2] <= (3,13) and sys.maxsize > 2**32))" >nul 2>nul && set "PY=python"
)
if not defined PY (
  echo.
  echo ERROR: hace falta Python 3.11, 3.12 o 3.13 de 64 bits.
  echo Instala "Windows installer (64-bit)" desde esta pagina y marca "Add python.exe to PATH":
  echo https://www.python.org/downloads/release/python-31210/
  goto fallo
)
echo       Usando: %PY%
%PY% -c "import os, sys; sys.exit(len(os.getcwd()) > 90)"
if errorlevel 1 (
  echo.
  echo ERROR: la ruta de esta carpeta es demasiado larga para Windows.
  echo Mueve la carpeta del proyecto a una ruta corta, por ejemplo C:\CryptoBot
  goto fallo
)

echo [2/4] Preparando entorno aislado en %VENV%...
if not exist "%VENV%\Scripts\python.exe" (
  %PY% -m venv "%VENV%"
  if errorlevel 1 goto fallo
)

echo [3/4] Instalando dependencias. Necesita internet; la primera vez descarga bastante...
"%VENV%\Scripts\python.exe" -m pip install --disable-pip-version-check -r requirements-exe.txt
if errorlevel 1 goto fallo
"%VENV%\Scripts\python.exe" -c "import torch"
if errorlevel 1 (
  echo.
  echo ERROR: PyTorch no se puede cargar en este equipo.
  echo Instala el runtime oficial de Microsoft y vuelve a ejecutar este archivo:
  echo https://aka.ms/vs/17/release/vc_redist.x64.exe
  goto fallo
)

echo [4/4] Creando el .exe...
"%VENV%\Scripts\python.exe" -m PyInstaller --noconfirm --clean crypto_binance.spec
if errorlevel 1 (
  echo.
  echo Si el programa esta abierto, cierralo y vuelve a ejecutar este archivo.
  goto fallo
)
if not exist "dist\%APP%\%APP%.exe" goto fallo

echo.
echo LISTO: "%CD%\dist\%APP%\%APP%.exe"
echo Mueve o copia siempre la carpeta completa, no solo el .exe.
if not defined CREAR_EXE_SIN_PAUSA pause
exit /b 0

:fallo
echo.
echo No se pudo crear el .exe. El motivo aparece en las lineas anteriores.
if not defined CREAR_EXE_SIN_PAUSA pause
exit /b 1
