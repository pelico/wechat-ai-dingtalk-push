"""单实例锁：同一台机器（同一用户）只允许一个采集+桥实例在跑。

为什么必须有：采集器把「读到哪了」记在 `~/.wechat-bridge/state.json`，
消息落在 `bridge/data/messages.json`。两个实例同时跑会：
  - 各自读同一份水位、各自推进、互相覆盖 → 表现为"消息时有时无"；
  - 对微信库做两份快照拷贝 → 磁盘和 IO 翻倍，且重复投递同一批消息；
  - 抢 8765 端口，后起的那个直接崩，但你已经以为它起来了。

实现：在 state.json 同目录放一把文件锁（Windows 用 msvcrt，POSIX 用 fcntl）。
进程退出/被杀时操作系统自动释放句柄，**不会留下需要手动清的"僵尸锁"**。
锁文件旁边写一份 holder.json 说明是谁占着（PID/端口/启动时间），
纯粹为了给人看，不参与判定。
"""
from __future__ import annotations

import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any

try:                      # Windows
    import msvcrt
except ImportError:       # POSIX（仅开发/测试环境会走到）
    msvcrt = None
    import fcntl


class AlreadyRunning(RuntimeError):
    """已有实例占着锁。holder 是占用者写下的信息（可能为空，仅用于提示）。"""

    def __init__(self, holder: dict[str, Any] | None):
        self.holder = holder or {}
        super().__init__("already running")


def default_dir() -> Path:
    """与采集器水位文件同目录：换 COLLECTOR_STATE 时锁跟着走。"""
    state = os.getenv("COLLECTOR_STATE", str(Path.home() / ".wechat-bridge" / "state.json"))
    return Path(state).parent


class SingleInstance:
    def __init__(self, lock_dir: Path | str | None = None, name: str = "bridge"):
        d = Path(lock_dir) if lock_dir else default_dir()
        self.lock_path = d / f"{name}.lock"
        self.info_path = d / f"{name}.holder.json"
        self._fh = None

    # ---- 占用 ----

    def acquire(self, info: dict[str, Any] | None = None) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        # a+b：不截断别人的锁文件；锁区固定为第 0 字节
        fh = open(self.lock_path, "a+b")
        if os.fstat(fh.fileno()).st_size == 0:
            fh.write(b"\0")
            fh.flush()
        fh.seek(0)
        try:
            if msvcrt is not None:
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            raise AlreadyRunning(self.read_holder()) from None
        self._fh = fh
        self._write_holder(info or {})

    def _write_holder(self, info: dict[str, Any]) -> None:
        payload = {
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "cwd": os.getcwd(),
            "exe": sys.executable,
            "argv": sys.argv[1:],
            **info,
        }
        try:
            self.info_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                                      encoding="utf-8")
        except OSError:
            pass

    # ---- 读取（不占用，仅供提示）----

    def read_holder(self) -> dict[str, Any]:
        try:
            return json.loads(self.info_path.read_text(encoding="utf-8")) or {}
        except (OSError, ValueError):
            return {}

    # ---- 释放 ----

    def release(self) -> None:
        if self._fh is None:
            return
        try:
            self._fh.seek(0)
            if msvcrt is not None:
                msvcrt.locking(self._fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            self._fh.close()
        except OSError:
            pass
        self._fh = None
        # 只删自己写的那份：两个实例（--allow-multi）并存时，
        # 后退出的一方不能把仍在使用者登记的占用信息一起删掉
        try:
            if self.read_holder().get("pid") == os.getpid():
                self.info_path.unlink()
        except OSError:
            pass


def describe(holder: dict[str, Any]) -> str:
    """把 holder 信息拼成一句人话，缺字段就说不知道。"""
    if not holder:
        return "占用者未留下信息（可能是旧版本实例）"
    bits = [f"PID {holder.get('pid', '?')}"]
    if holder.get("port"):
        bits.append(f"端口 {holder['port']}")
    if holder.get("started_at"):
        bits.append(f"启动于 {holder['started_at']}")
    if holder.get("cwd"):
        bits.append(f"目录 {holder['cwd']}")
    return " · ".join(bits)
