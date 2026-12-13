"""一键启动器：双击即起「采集 + 面板」，自动打开浏览器。

设计约束（与 run_all.py 一致，不改红线）：
  - 不碰微信：只把 run_all.py 作为子进程拉起，采集器自身仍是只读快照 + mode=ro
  - 不重复启动：先探 /api/health，已经在跑就只开浏览器，不再拉第二个进程
  - 无黑窗：用 pythonw.exe + CREATE_NO_WINDOW / DETACHED_PROCESS，日志落文件
  - 失败要说话：pythonw 没有控制台，出错用 MessageBox 弹窗并附带日志尾部

用法（一般由桌面快捷方式调用，正常不需要手敲）：
    pythonw launcher.py                # 启动（已在跑则只开浏览器）
    pythonw launcher.py --no-browser   # 只启动，不开浏览器
    pythonw launcher.py --timeout 60   # 等待服务就绪的最长秒数
    pythonw launcher.py --autostart-on / --autostart-off   # 开机自启开关
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOG_DIR = ROOT / "wechatauto_logs"
HOST = os.getenv("BRIDGE_HOST", "127.0.0.1")
PORT = int(os.getenv("BRIDGE_PORT", "8765"))
BASE = f"http://{HOST}:{PORT}"
QUIET = False

sys.path.insert(0, str(ROOT))
import single_instance as si  # noqa: E402  （与 run_all 共用同一把锁）


# ---------------- 小工具 ----------------

def _msg(title: str, text: str, icon: int = 0x40) -> None:
    """无控制台时唯一能让人看见的报错方式（0x10=错误 0x40=信息 0x30=警告）。

    --quiet（开机自启用）时不弹窗，改写日志，避免每次登录都被框住。
    """
    if QUIET:
        print(f"[{title}] {text}")
        return
    try:
        ctypes.windll.user32.MessageBoxW(None, text, title, icon)
    except Exception:
        pass


def _lock_held_by_other() -> dict | None:
    """试占一下锁：占得到说明没人在跑（立刻释放），占不到就返回占用者信息。"""
    probe = si.SingleInstance()
    try:
        probe.acquire({})
        probe.release()
        return None
    except si.AlreadyRunning as e:
        return e.holder


def _health(timeout: float = 1.5) -> dict | None:
    """服务在跑就返回 /api/health 的 JSON，否则 None。"""
    try:
        with urllib.request.urlopen(f"{BASE}/api/health", timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _port_busy() -> bool:
    """端口被占但不是我们的服务（health 不通却连得上），用来区分「别的东西占了 8765」。"""
    import socket
    with socket.socket() as s:
        s.settimeout(0.8)
        return s.connect_ex((HOST, PORT)) == 0


def _pythonw() -> str:
    """优先用 pythonw.exe：同样跑脚本，但不分配控制台窗口。"""
    exe = Path(sys.executable)
    cand = exe.with_name("pythonw.exe")
    return str(cand if cand.exists() else exe)


def _tail(path: Path, n: int = 20) -> str:
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return "(日志文件读不到)"
    return "\n".join(lines[-n:]) or "(日志为空)"


# ---------------- 启动 ----------------

def start(timeout: float = 45.0) -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log = LOG_DIR / f"bridge_{datetime.now():%Y%m%d_%H%M%S}.log"

    with open(log, "w", encoding="utf-8") as fh:
        flags = 0
        if hasattr(subprocess, "DETACHED_PROCESS"):
            flags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
        # LAUNCH_ARGS 透传给 run_all.py：主要用于排障/演练
        # （如 LAUNCH_ARGS="--web-only --demo" 只起面板、不碰微信）
        extra = os.getenv("LAUNCH_ARGS", "").split()
        proc = subprocess.Popen(
            [_pythonw(), "-X", "utf8", "-u", str(ROOT / "run_all.py"), *extra],
            cwd=str(ROOT), stdout=fh, stderr=subprocess.STDOUT,
            creationflags=flags, close_fds=True,
        )

    deadline = time.time() + timeout
    while time.time() < deadline:
        if _health():
            return 0
        if proc.poll() is not None:
            _msg("微信只读桥 · 启动失败",
                 f"进程已退出（退出码 {proc.returncode}）。\n\n"
                 f"日志：{log}\n\n{_tail(log)}", 0x10)
            return 1
        time.sleep(0.5)

    _msg("微信只读桥 · 启动超时",
         f"等了 {timeout:.0f} 秒面板仍未响应。\n\n日志：{log}\n\n{_tail(log)}", 0x30)
    return 1


# ---------------- 开机自启 ----------------

def _startup_dir() -> Path:
    return Path(os.environ["APPDATA"]) / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Startup"


def _shortcut_path() -> Path:
    return _startup_dir() / "微信只读桥.lnk"


def autostart(on: bool) -> int:
    """走 WScript.Shell 建/删 .lnk，避免依赖 pywin32（venv 里有，便携包不一定有）。"""
    lnk = _shortcut_path()
    if not on:
        if lnk.exists():
            lnk.unlink()
            _msg("开机自启", f"已关闭，删除：\n{lnk}", 0x40)
        else:
            _msg("开机自启", "本来就没开。", 0x40)
        return 0

    ps = (
        "$s=(New-Object -ComObject WScript.Shell).CreateShortcut($env:LNK);"
        "$s.TargetPath=$env:PY;"
        "$s.Arguments='\"' + $env:SCRIPT + '\" --quiet --no-browser';"
        "$s.WorkingDirectory=$env:WD;"
        "$s.WindowStyle=7;"
        "$s.Description='微信只读桥（开机自启，不弹浏览器）';"
        "$s.Save()"
    )
    env = {**os.environ, "LNK": str(lnk), "PY": _pythonw(),
           "SCRIPT": str(Path(__file__).resolve()), "WD": str(ROOT)}
    r = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                       env=env, capture_output=True, text=True, errors="replace")
    if r.returncode != 0 or not lnk.exists():
        _msg("开机自启", f"创建失败：\n{r.stderr.strip()[:500]}", 0x10)
        return 1
    _msg("开机自启", f"已开启（登录后后台启动，不弹浏览器）：\n{lnk}", 0x40)
    return 0


# ---------------- 入口 ----------------

def main() -> int:
    global QUIET
    ap = argparse.ArgumentParser(description="微信只读桥 · 一键启动器")
    ap.add_argument("--no-browser", action="store_true", help="启动后不打开浏览器")
    ap.add_argument("--timeout", type=float, default=45.0, help="等待服务就绪的秒数")
    ap.add_argument("--quiet", action="store_true", help="不弹任何窗（开机自启用）")
    ap.add_argument("--autostart-on", action="store_true")
    ap.add_argument("--autostart-off", action="store_true")
    args = ap.parse_args()
    QUIET = args.quiet

    if args.autostart_on or args.autostart_off:
        return autostart(args.autostart_on)

    # 已在跑：提示一句、开面板，绝不再拉第二个实例
    # （两个实例共用 state.json 水位，会互相覆盖，表现为消息时有时无）
    h = _health()
    if h:
        _msg("微信只读桥 · 已在运行",
             f"检测到已经在运行，本次不会重复启动。\n\n"
             f"面板：{BASE}\n已入库：{h.get('messages', '?')} 条\n\n"
             f"如需重启，请先运行「停止」。", 0x40)
        if not args.no_browser:
            webbrowser.open(BASE)
        return 0

    # 面板不响应，但锁被占着：说明另一个实例正在启动或已经卡住
    holder = _lock_held_by_other()
    if holder:
        _msg("微信只读桥 · 已有实例占用",
             f"另一个实例正占着（{si.describe(holder)}），但面板还没响应。\n\n"
             f"刚启动的话请等十几秒再双击；一直没反应就先运行「停止」。", 0x30)
        return 1

    if _port_busy():
        _msg("微信只读桥 · 端口被占用",
             f"{HOST}:{PORT} 被别的程序占着，但 /api/health 不响应。\n"
             f"先关掉占用者，或改用 BRIDGE_PORT 指定其它端口。", 0x10)
        return 1

    code = start(args.timeout)
    if code == 0 and not args.no_browser:
        webbrowser.open(BASE)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
