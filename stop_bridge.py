"""一键停止：结束监听面板端口的进程树（含 venv 启动器派生的子进程）。

为什么需要它：本机一键启动是「无窗口后台」，没有黑窗可以关；任务管理器里
又会有两个同名 python 进程，容易关错。直接按端口找属主更可靠。

用法：
    pythonw stop_bridge.py        # 停止（会有确认框）
    pythonw stop_bridge.py --yes  # 不确认，直接停
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import subprocess
import time
import urllib.error
import urllib.request

HOST = os.getenv("BRIDGE_HOST", "127.0.0.1")
PORT = int(os.getenv("BRIDGE_PORT", "8765"))
BASE = f"http://{HOST}:{PORT}"
QUIET = False   # --quiet：不弹窗，改为打印（脚本/自动化里用，否则 MessageBox 会阻塞）


def _msg(title: str, text: str, icon: int = 0x40) -> None:
    if QUIET:
        print(f"[{title}] {text}")
        return
    try:
        ctypes.windll.user32.MessageBoxW(None, text, title, icon)
    except Exception:
        pass


def _health() -> dict | None:
    try:
        with urllib.request.urlopen(f"{BASE}/api/health", timeout=1.5) as r:
            return json.loads(r.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _run(cmd: list[str]) -> tuple[int, str]:
    """跑系统命令并解码输出。

    不能用 text=True：中文 Windows 的 netstat / taskkill 输出是 cp936，
    按 UTF-8 解码会在读取线程里抛 UnicodeDecodeError，stdout 直接变 None。
    """
    try:
        r = subprocess.run(cmd, capture_output=True, timeout=20)
    except (OSError, subprocess.SubprocessError) as e:
        return 1, str(e)
    enc = "mbcs" if os.name == "nt" else "utf-8"
    out = b"".join(x for x in (r.stdout, r.stderr) if x)
    return r.returncode, out.decode(enc, errors="replace")


def _pids_on_port() -> list[int]:
    """从 netstat 里捞 LISTENING 的属主 PID（不依赖 psutil）。"""
    code, out = _run(["netstat", "-ano", "-p", "TCP"])
    if code != 0 and not out:
        return []
    pids: list[int] = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 5 and parts[3] == "LISTENING" and parts[1].endswith(f":{PORT}"):
            try:
                pids.append(int(parts[4]))
            except ValueError:
                pass
    return pids


def _graceful_shutdown(token: str = "") -> bool:
    """先走优雅停止：POST /api/shutdown（服务端会先落盘消息 + 持久化投递缓冲，
    再让采集循环退出）。成功返回 True；失败/超时返回 False，调用方回退 taskkill。

    token：可选 Bearer（本机回环通常无鉴权，留空即可；设了 BRIDGE_TOKEN 时从
    桥的数据目录读，或由环境变量传入）。
    """
    try:
        req = urllib.request.Request(f"{BASE}/api/shutdown", data=b"{}", method="POST")
        req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, timeout=3) as r:
            return r.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


def main() -> int:
    global QUIET
    ap = argparse.ArgumentParser(description="微信只读桥 · 一键停止")
    ap.add_argument("--yes", action="store_true", help="跳过确认")
    ap.add_argument("--quiet", action="store_true",
                    help="不弹窗只打印（脚本里用；否则 MessageBox 会阻塞等待点击）")
    args = ap.parse_args()
    QUIET = args.quiet

    pids = _pids_on_port()
    if not pids:
        _msg("微信只读桥", f"{HOST}:{PORT} 上没有在跑的服务。", 0x40)
        return 0

    h = _health()
    total = h.get("messages") if isinstance(h, dict) else "?"
    if not args.yes and not QUIET:
        # 0x04|0x01 = 是/否 + 问号图标；6 = IDYES
        r = ctypes.windll.user32.MessageBoxW(
            None,
            f"要停止占用 {HOST}:{PORT} 的进程吗？\n\n进程 PID：{', '.join(map(str, pids))}\n"
            f"当前已入库：{total} 条\n\n（不会删除任何消息与配置，重启即恢复）",
            "微信只读桥 · 停止", 0x04 | 0x20)
        if r != 6:
            return 0

    # 优先优雅停止：让服务自己落盘 + 退出（避免强杀丢掉最后几秒的消息与投递缓冲）
    if _graceful_shutdown():
        # 给进程一点时间收尾退出（采集循环下轮 sleep 返回 + web 关闭）
        for _ in range(30):
            if not _pids_on_port():
                _msg("微信只读桥", f"已停止（PID {', '.join(map(str, pids))}，数据已安全落盘）。", 0x40)
                return 0
            time.sleep(0.2)

    # 优雅停止失败或超时：回退到强制结束（原有行为）
    failed: list[str] = []
    for pid in pids:
        code, out = _run(["taskkill", "/PID", str(pid), "/T", "/F"])
        if code != 0:
            failed.append(f"{pid}: {out.strip()[:200]}")

    still = _pids_on_port()
    if still:
        _msg("微信只读桥 · 停止失败",
             "以下 PID 仍在监听：\n" + "\n".join(map(str, still)) +
             ("\n\n" + "\n".join(failed) if failed else ""), 0x10)
        return 1
    _msg("微信只读桥", f"已停止（PID {', '.join(map(str, pids))}）。", 0x40)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
