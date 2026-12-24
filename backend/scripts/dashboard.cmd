@echo off
setlocal
chcp 65001 >nul
pushd "%~dp0..\.." || exit /b 1
set "PYTHONHOME="
set "PYTHONPATH="
set "PATH=%CD%\.conda\Library\bin;%CD%\.conda\Scripts;%CD%\.conda;%PATH%"
".\.conda\python.exe" -B -u -X utf8 -m backend.api --open %*
set "status=%errorlevel%"
popd
exit /b %status%
