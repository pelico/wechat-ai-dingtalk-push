@echo off
setlocal enabledelayedexpansion
chcp 936 >nul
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
rem 依赖缓存：首次构建装好后整份 python 环境回写到 vendor，之后重建直接复用，
rem 不再联网下载（首次那 11MB 解释器 + 依赖在本机曾慢到 30 分钟）。
set VENDOR=vendor
set PYENV=%VENDOR%\pyenv-%PY_VER%-amd64

echo [1/6] 检查源文件...
if not exist run_all.py            goto :fail_nosrc
if not exist collector\host_collector.py goto :fail_nosrc
if not exist bridge\app.py         goto :fail_nosrc
if not exist bridge\static\index.html goto :fail_nosrc
if not exist single_instance.py    goto :fail_nosrc

echo [2/6] 清理并创建目录...
if exist "%DIST%" rmdir /s /q "%DIST%"
mkdir "%DIST%\python" 2>nul
mkdir "%DIST%\app" 2>nul
if errorlevel 1 goto :fail

rem ---- Python 运行环境：优先用本地缓存，缓存缺失才联网 ----
if exist "%PYENV%\python.exe" goto :pyenv_cached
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

rem 装好的环境整份存为缓存：下次重建走 :pyenv_cached，不再碰网络
if not exist "%VENDOR%" mkdir "%VENDOR%"
echo        回写依赖缓存到 %PYENV%（下次重建无需联网）...
if exist "%PYENV%" rmdir /s /q "%PYENV%"
xcopy /e /i /y /q "%DIST%\python" "%PYENV%" >nul
if errorlevel 1 echo        [warn] 缓存写入失败（不影响本次产物，只是下次还得联网）
goto :pyenv_ready

:pyenv_cached
echo [3/6] 命中本地缓存 %PYENV%
echo        跳过下载解释器与 pip 安装（离线可用，重建只需几十秒）
xcopy /e /i /y /q "%PYENV%" "%DIST%\python" >nul
if errorlevel 1 goto :fail
echo [4/6] 依赖来自缓存，跳过 pip

:pyenv_ready
echo [5/6] 复制项目文件...
xcopy /e /i /y collector "%DIST%\app\collector" >nul
if errorlevel 1 goto :fail
xcopy /e /i /y bridge    "%DIST%\app\bridge"    >nul
if errorlevel 1 goto :fail
copy /y run_all.py "%DIST%\app\" >nul
copy /y single_instance.py "%DIST%\app\" >nul
copy /y launcher.py    "%DIST%\app\" >nul
copy /y stop_bridge.py "%DIST%\app\" >nul
copy /y README.md  "%DIST%\app\" >nul
rem 账号固定文件只带模板（全是注释行）。仓库根目录若填过真实 account.txt 也绝不复制：
rem 那里面是本机真实账号目录名（含 wxid）。用户在产物的 app\account.txt 里自己填。
copy /y account.txt.example "%DIST%\app\account.txt" >nul
if exist docs xcopy /e /i /y docs "%DIST%\docs" >nul

rem 数据目录必须清空：xcopy 会把本机的 messages.json（真实聊天记录）、
rem sessions.json、familysql_queue.jsonl（待投消息）以及 config.json
rem （familysql 地址 / Token / 白名单）一起打进产物 —— 那等于把聊天记录
rem 连同凭据分发给别人。产物只带空目录，首次运行自动重建。
if exist "%DIST%\app\bridge\data" rmdir /s /q "%DIST%\app\bridge\data"
mkdir "%DIST%\app\bridge\data" 2>nul
rem 运行日志同样不能带出去（里面有账号 wxid 和会话名）
if exist "%DIST%\app\wechatauto_logs" rmdir /s /q "%DIST%\app\wechatauto_logs"
if exist "%DIST%\app\bridge\__pycache__" rmdir /s /q "%DIST%\app\bridge\__pycache__"
if exist "%DIST%\app\collector\__pycache__" rmdir /s /q "%DIST%\app\collector\__pycache__"

rem 自检：产物里不允许出现任何真实数据文件，出现即构建失败
if exist "%DIST%\app\bridge\data\messages.json" goto :fail_leak
if exist "%DIST%\app\bridge\data\config.json"   goto :fail_leak
if exist "%DIST%\app\bridge\data\familysql_queue.jsonl" goto :fail_leak
if exist "%DIST%\app\wechatauto_logs" goto :fail_leak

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

rem 一键启动：无黑窗后台起服务 + 自动开面板；已在跑则只提示并开面板
(
    echo @echo off
    echo cd /d "%%~dp0app"
    echo "..\python\pythonw.exe" -X utf8 -u launcher.py %%*
) > "%DIST%\start.bat"

rem 一键停止：按端口找属主，结束整棵进程树（无窗运行没有黑窗可关）
(
    echo @echo off
    echo cd /d "%%~dp0app"
    echo "..\python\pythonw.exe" -X utf8 stop_bridge.py %%*
) > "%DIST%\stop.bat"

rem 版本戳：产物拷到别的机器后，能一眼看出它是从哪个提交构建的
set GITREV=unknown
set GITDIRTY=
for /f "delims=" %%i in ('git rev-parse --short HEAD 2^>nul') do set GITREV=%%i
for /f "delims=" %%i in ('git status --porcelain 2^>nul') do set GITDIRTY=+dirty
(
    echo build_time=%DATE% %TIME%
    echo git_commit=%GITREV%%GITDIRTY%
    echo python=embeddable 3.11.9 amd64
) > "%DIST%\BUILD.txt"

rem 清理临时文件
del /q "%TEMP%\%PY_ZIP%" 2>nul
del /q "%TEMP%\get-pip.py" 2>nul

echo.
echo ============================================================
echo  构建完成: %CD%\%DIST%
echo.
echo  首次使用（务必按 docs\真机验证纪律-小号先行.md 执行）:
echo    1. 确认微信已登录, 双击 run-dry.bat 单次试跑（不推送、不写水位）
echo       通过标准: 有 [pass] 行 + [info] 采集账号 是你要的号 + 无 [error]
echo       首次运行以「当前最新」为起点, 显示「无新消息」属正常
echo    2. 登录过多个号: 用记事本打开 app\account.txt 填入账号目录名（必填）
echo    3. 观察点 1（30 分钟账号无异常）后, 双击 start.bat 后台常驻
echo       （自动打开面板，无黑窗；已在运行时会提示而不重复启动）
echo       面板: http://127.0.0.1:8765    停止: 双击 stop.bat
echo       run.bat 是带日志窗口的前台模式，排障时用
echo.
echo  依赖缓存: %PYENV%
echo    已存在则跳过联网（本次若为下载安装，已自动回写）
echo    想强制重装依赖: 删掉该目录后重跑本脚本
echo  构建来源: %GITREV%%GITDIRTY%   (版本戳见 %DIST%\BUILD.txt)
echo  自检: python 内已装 wechatauto-replica==1.3.0.3 --no-deps; 产物不含真实数据/账号名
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
