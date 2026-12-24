@echo off
setlocal EnableExtensions DisableDelayedExpansion
chcp 65001 >nul
title Steam - 夜间全量采集
pushd "%~dp0..\.."
if errorlevel 1 goto no_root
set "PYTHONHOME="
set "PYTHONPATH="
set "PYTHONUTF8=1"
set "PY=.\.conda\python.exe"
set "PATH=%CD%\.conda\Library\bin;%CD%\.conda\Scripts;%CD%\.conda;%PATH%"
if not exist "%PY%" goto no_python
if /i "%~1"=="--check" goto check
if not "%~1"=="" goto usage

echo 正在续采或启动批次 final。自动跳过已完成任务，Steam 和 SteamCharts 请求间隔至少 2 秒。
echo 采集期间允许熄屏，临时断网会自动等待并继续。按 Ctrl+C 可主动停止。
echo 请保持接通电源和网络，不要合盖或关闭此窗口。
echo 本轮数据保存在 data\pending\final，原有归档不受影响。
echo.
"%PY%" -B -u -m backend.crawler collect --interval 2 --overnight
if not "%errorlevel%"=="0" goto failed
echo.
echo 采集完成，数据已冻结在 data\pending\final。
goto done

:check
echo 正在进行离线检查，不发出采集请求。
"%PY%" -B -u -m backend.crawler status
if errorlevel 1 goto failed
echo 采集环境检查通过。
goto done

:no_python
echo 缺少 .conda\python.exe，请先按 README 配置项目环境。
goto failed

:usage
echo 双击本文件启动采集，或使用 --check 进行离线检查。
goto failed

:done
popd
exit /b 0

:failed
popd
echo.
echo 未能正常完成。采集日志见 data\pending\final\crawler\crawler.log。
if /i not "%~1"=="--check" timeout /t 30 >nul
exit /b 1

:no_root
echo 无法进入项目目录，请将启动文件保留在项目的 backend\scripts 文件夹内。
timeout /t 30 >nul
exit /b 1
