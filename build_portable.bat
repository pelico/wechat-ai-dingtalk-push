@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul
title WeChat Bridge 便携包构建

rem ============================================================
rem  build_portable.bat — 生成免安装便携包
rem  产物: dist\wechat-bridge-portable\
rem    python\   官方 embeddable Python 3.11 (amd64) + 最小依赖
rem    app\      本项目代码 (run_all.py / collector / bridge)
rem    docs\     文档（含真机验证纪律）
rem    run.bat   启动面板+采集    run-dry.bat  单次 dry-run
rem
rem  红线说明: 本脚本以 --no-deps 安装 wechatauto-replica，
rem  界面库(pyautogui/uiautomation/opencv 等)不会进入产物；
rem  便携 python 是磁盘上的真实环境，采集器的加载隔离/审计钩子
rem  原样生效。需要联网（下载 Python zip 与 pip 依赖）。
rem ============================================================

set PY_VER=3.11.9
set PY_ZIP=python-%PY_VER%-embed-amd64.zip
set PY_URL=https://www.python.org/ftp/python/%PY_VER%/%PY_ZIP%
set DIST=dist\wechat-bridge-portable

echo [1/6] 检查源文件...
if not exist run_all.py            goto :fail_nosrc
if not exist collector\host_collector.py goto :fail_nosrc
if not exist bridge\app.py         goto :fail_nosrc
if not exist bridge\static\index.html goto :fail_nosrc

echo [2/6] 清理并创建目录...
if exist "%DIST%" rmdir /s /q "%DIST%"
mkdir "%DIST%\python" 2>nul
mkdir "%DIST%\app" 2>nul
if errorlevel 1 goto :fail

echo [3/6] 下载 Python %PY_VER% embeddable (amd64)...
echo        %PY_URL%
curl.exe -L -f -sS -o "%TEMP%\%PY_ZIP%" "%PY_URL%"
if errorlevel 1 (
    echo        curl 不可用，改用 PowerShell 下载...
    powershell -NoProfile -Command "[Net.ServicePointManager]::SecurityProtocol=[Net.SecurityProtocolType]::Tls12; Invoke-WebRequest -Uri '%PY_URL%' -OutFile '%TEMP%\%PY_ZIP%'"
    if errorlevel 1 goto :fail
)
echo        解压...
powershell -NoProfile -Command "Expand-Archive -Force '%TEMP%\%PY_ZIP%' '%CD%\%DIST%\python'"
if errorlevel 1 goto :fail

rem 启用 site-packages（embeddable 默认关闭 import site）
(
    echo python311.zip
    echo .
    echo Lib\site-packages
    echo import site
) > "%DIST%\python\python311._pth"

echo        安装 pip...
curl.exe -L -f -sS -o "%TEMP%\get-pip.py" https://bootstrap.pypa.io/get-pip.py
if errorlevel 1 (
    powershell -NoProfile -Command "[Net.ServicePointManager]::SecurityProtocol=[Net.SecurityProtocolType]::Tls12; Invoke-WebRequest -Uri 'https://bootstrap.pypa.io/get-pip.py' -OutFile '%TEMP%\get-pip.py'"
    if errorlevel 1 goto :fail
)
"%DIST%\python\python.exe" "%TEMP%\get-pip.py" --no-warn-script-location -q
if errorlevel 1 goto :fail

echo [4/6] 安装依赖（最小化：先 no-deps 装采集核心，再装桥依赖）...
"%DIST%\python\python.exe" -m pip install -q --no-deps wechatauto-replica==1.3.0.3
if errorlevel 1 goto :fail
"%DIST%\python\python.exe" -m pip install -q cryptography colorama zstandard requests pywin32 fastapi uvicorn
if errorlevel 1 goto :fail

echo [5/6] 复制项目文件...
xcopy /e /i /y collector "%DIST%\app\collector" >nul
if errorlevel 1 goto :fail
xcopy /e /i /y bridge    "%DIST%\app\bridge"    >nul
if errorlevel 1 goto :fail
copy /y run_all.py "%DIST%\app\" >nul
copy /y README.md  "%DIST%\app\" >nul
if exist docs xcopy /e /i /y docs "%DIST%\docs" >nul

rem 数据目录必须清空：xcopy 会把本机的 messages.json（真实聊天记录）、
rem sessions.json、familysql_queue.jsonl（待投消息）以及 config.json
rem （familysql 地址 / Token / 白名单）一起打进产物 —— 那等于把聊天记录
rem 连同凭据分发给别人。产物只带空目录，首次运行自动重建。
if exist "%DIST%\app\bridge\data" rmdir /s /q "%DIST%\app\bridge\data"
mkdir "%DIST%\app\bridge\data" 2>nul
if exist "%DIST%\app\bridge\__pycache__" rmdir /s /q "%DIST%\app\bridge\__pycache__"
if exist "%DIST%\app\collector\__pycache__" rmdir /s /q "%DIST%\app\collector\__pycache__"

rem 自检：产物里不允许出现任何真实数据文件，出现即构建失败
if exist "%DIST%\app\bridge\data\messages.json" goto :fail_leak
if exist "%DIST%\app\bridge\data\config.json"   goto :fail_leak
if exist "%DIST%\app\bridge\data\familysql_queue.jsonl" goto :fail_leak

echo [6/6] 生成启动脚本...
(
    echo @echo off
    echo title WeChat Bridge
    echo cd /d "%%~dp0app"
    echo "..\python\python.exe" run_all.py %%*
    echo pause
) > "%DIST%\run.bat"

(
    echo @echo off
    echo title WeChat Bridge dry-run
    echo cd /d "%%~dp0app"
    echo "..\python\python.exe" run_all.py --once --dry-run %%*
    echo pause
) > "%DIST%\run-dry.bat"

rem 清理临时文件
del /q "%TEMP%\%PY_ZIP%" 2>nul
del /q "%TEMP%\get-pip.py" 2>nul

echo.
echo ============================================================
echo  构建完成: %CD%\%DIST%
echo.
echo  首次使用（务必按 docs\真机验证纪律-小号先行.md 执行）:
echo    1. 确认微信已登录, 双击 run-dry.bat 单次试跑
echo       通过标准: 两行 [pass] + 打印真实消息 + 无 [error]
echo    2. 观察点 1（30 分钟账号无异常）后, 双击 run.bat 常驻
echo       浏览器打开 http://127.0.0.1:8765 查看面板
echo.
echo  自检: "..\python" 内已装 wechatauto-replica==1.3.0.3 --no-deps
echo  更新: 微信升级后重跑本脚本即可重建
echo ============================================================
pause
exit /b 0

:fail_nosrc
echo [错误] 请在仓库根目录运行本脚本（缺少 run_all.py / collector / bridge）
pause
exit /b 1

:fail_leak
echo.
echo [错误] 产物里残留真实数据（messages.json / config.json / familysql_queue.jsonl）。
echo        这会把聊天记录和外发凭据一起分发出去，已中止构建。
echo        请检查 [5/6] 之后的清理步骤是否被注释掉。
pause
exit /b 1

:fail
echo.
echo [错误] 构建失败，查看上方报错信息。常见原因:
echo   - 网络不通（Python zip / pypi 下载失败）
echo   - 杀软拦截 python.exe 写入（加入信任后重试）
pause
exit /b 1
