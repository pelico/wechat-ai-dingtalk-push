"""宿主机只读采集器：调用 wechatauto-replica 的 WeChatDB 读库 API。

安全约束（红线，三层强制，不再依赖自觉）：
  1. 加载隔离：importlib 空包壳绕过 wechatauto/__init__.py（该文件会拉起
     wx/guia/moment/media 全部模块），只执行 logger.py 与 db.py
  2. 运行时拦截：sys.addaudithook 挂 import 审计钩子，任何被禁止的
     import（发送/UIA/朋友圈/媒体/界面能力库）当场抛 ImportError
  3. 启动自检：建库后断言进程内只存在只读模块，越界立即退出
  - 只调用 get_new_messages / get_sessions / get_nickname 等只读方法
  - 不写微信任何数据；解密缓存与水位文件均在 TEMP/用户目录，不碰微信目录

运行位置：Windows 宿主机（需访问微信进程内存提取密钥，容器内无法完成）。
数据去向：HTTP POST 到桥服务 /api/ingest（默认 127.0.0.1 回环）。

环境变量：
  COLLECTOR_STATE      水位文件路径（默认 ~/.wechat-bridge/state.json）
  BRIDGE_URL           桥服务地址（默认 http://127.0.0.1:8765）
  BRIDGE_TOKEN         桥服务 Bearer Token（建议必设）
  POLL_INTERVAL        轮询间隔秒（默认 10）
  BATCH_LIMIT          单会话单批最多拉取条数（默认 200）
  COLLECT_CHATS        会话白名单，逗号分隔 username（留空 = 全部会话）
  FULL_SWEEP_EVERY     每 N 轮做一次全量扫描（预筛关闭窗口，默认 30；1 = 每轮全量）
  NICK_REFRESH_EVERY   每 N 轮刷新一次昵称映射（默认 30）
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

try:
    import requests
except ImportError:
    requests = None  # 延迟报错，--dry-run 模式不需要

STATE_PATH = Path(os.getenv("COLLECTOR_STATE", str(Path.home() / ".wechat-bridge" / "state.json")))
BRIDGE_URL = os.getenv("BRIDGE_URL", "http://127.0.0.1:8765").rstrip("/")
BRIDGE_TOKEN = os.getenv("BRIDGE_TOKEN", "").strip()
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "10"))
BATCH_LIMIT = int(os.getenv("BATCH_LIMIT", "200"))
FULL_SWEEP_EVERY = max(1, int(os.getenv("FULL_SWEEP_EVERY", "30")))
NICK_REFRESH_EVERY = max(1, int(os.getenv("NICK_REFRESH_EVERY", "30")))
# 白名单：为空集合表示监听全部会话
ALLOW_CHATS = {c.strip() for c in os.getenv("COLLECT_CHATS", "").split(",") if c.strip()}

# ---------------------------------------------------------------------------
# 红线 2：运行时 import 审计钩子（必须在加载 wechatauto 之前安装）
# ---------------------------------------------------------------------------
# 界面能力库黑名单：发送/UIA/OCR/图像识别相关第三方库，一个都不许进内存。
# （db.py 的真实依赖 cryptography/colorama/zstandard/pywin32/requests 均不在名单内）
_FORBIDDEN_LIBS = (
    "pyautogui", "uiautomation", "winrt", "winsdk", "comtypes",
    "cv2", "PIL", "numpy", "pywinauto",
)
# wechatauto 子模块白名单：db.py 实际依赖只有 logger（及 logger 带出的 param）。
# 其余子模块（wx/guia/moment/media/uia_driver/forward/sender/accessibility/
# auto_download/recall/msgs/uia/ui/...）一律在 import 处即拦，不靠事后兜底。
_READONLY_WECHATAUTO = {"logger", "db", "param"}


def install_import_guard() -> None:
    """给当前进程挂 import 审计钩子：被禁止的 import 当场抛 ImportError。

    注意审计钩子一旦安装不可移除——这是特性不是缺陷。即使日后代码改动
    手滑写错 import，也会在这里 fail-fast，而不是静默加载写能力模块。
    """
    def _guard(event, args):
        if event == "import" and args:
            name = args[0] or ""
            for f in _FORBIDDEN_LIBS:
                if name == f or name.startswith(f + "."):
                    raise ImportError(f"[红线] 禁止的界面能力库 import: {name}")
            if name == "wechatauto" or name.startswith("wechatauto."):
                sub = name.split(".")[1] if "." in name else ""
                # 空包壳已注入 sys.modules 时合法路径不会触发裸包名 import 事件；
                # 触发了说明有人在走正常 import（会执行 __init__.py 拉起全部模块）→ 拦
                if not sub or sub not in _READONLY_WECHATAUTO:
                    raise ImportError(f"[红线] 非只读模块 import: {name}")
    sys.addaudithook(_guard)
    print("[pass] import 审计钩子已安装（红线 2/3：wechatauto 白名单 + 界面库黑名单）")


# ---------------------------------------------------------------------------
# 红线 3：启动自检——进程内只允许出现只读模块
# ---------------------------------------------------------------------------
_ALLOWED_MODULES = {"wechatauto", "wechatauto.logger", "wechatauto.db", "wechatauto.param"}


def assert_readonly_modules() -> None:
    loaded = {k for k in sys.modules if k.startswith("wechatauto")}
    bad = loaded - _ALLOWED_MODULES
    if bad:
        raise SystemExit(f"[红线] 检测到非只读模块被加载: {sorted(bad)}")
    print(f"[pass] 只读模块边界成立: {sorted(loaded)}（红线 3/3）")


def load_state() -> dict[str, Any]:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"seq": {}}


def save_state(state: dict[str, Any]) -> None:
    """原子落盘：先写临时文件再 os.replace，避免进程中断留下半截 JSON。"""
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(STATE_PATH.suffix + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def build_db():
    """绕过 wechatauto/__init__.py 加载，只导入 logger.py 与 db.py。

    原因：wechatauto/__init__.py 会 import wx(UIA 发送)/moment/guia/media 等
    所有模块。普通 `import wechatauto.db` 会先执行 __init__.py，导致写能力
    模块被加载——虽然不调用，但不满足"禁止涉及"的红线。这里用 importlib
    构造空包壳，只加载 db.py 实际依赖的两个子模块。
    """
    import importlib.util
    import types

    # 只定位包路径，不执行 __init__.py（find_spec 对未导入的包不会初始化它）
    spec = importlib.util.find_spec("wechatauto")
    if spec is None or not spec.submodule_search_locations:
        raise ImportError("未找到 wechatauto 包，请先 pip install wechatauto-replica")
    pkg_dir = Path(next(iter(spec.submodule_search_locations)))

    # 构造空包壳，__init__.py 永不被加载 → wx/guia/moment/media 等不会进内存
    shell = types.ModuleType("wechatauto")
    shell.__path__ = [str(pkg_dir)]
    shell.__package__ = "wechatauto"
    sys.modules["wechatauto"] = shell

    def _load_submodule(name: str):
        path = pkg_dir / f"{name}.py"
        spec = importlib.util.spec_from_file_location(f"wechatauto.{name}", path)
        if spec is None or spec.loader is None:
            raise ImportError(f"无法加载 {path}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[f"wechatauto.{name}"] = mod
        spec.loader.exec_module(mod)
        return mod

    _load_submodule("logger")
    db_mod = _load_submodule("db")
    print("[info] 已加载只读模块: wechatauto.logger, wechatauto.db")
    print("[info] 未加载: wx / guia / moment / media / auto_download / recall 等写与界面模块")

    db_dir = os.getenv("WECHAT_DB_DIR", "").strip() or None
    try:
        return db_mod.WeChatDB(db_dir=db_dir) if db_dir else db_mod.WeChatDB()
    except RuntimeError as e:
        raise SystemExit(
            f"[error] {e}\n"
            "请先登录 Windows 微信 4.x（需存在 xwechat_files/<账号>/db_storage/）。\n"
            "如数据目录非默认位置，可设置环境变量 WECHAT_DB_DIR 指向 xwechat_files 根目录。"
        ) from e


# ---------------------------------------------------------------------------
# 昵称映射（内存缓存，按 NICK_REFRESH_EVERY 轮刷新，避免每轮重查 contact 库）
# ---------------------------------------------------------------------------
_nick_map: dict[str, str] = {}
_self_wxid: str = ""


def refresh_nick_map(db, sessions: list[dict[str, Any]]) -> None:
    global _nick_map, _self_wxid
    nick: dict[str, str] = {}
    for s in sessions:
        u = s.get("user") or s.get("username") or s.get("wxid") or ""
        if u and u not in nick:
            try:
                n = db.get_nickname(u)
                if n and n != u:
                    nick[u] = n
            except Exception:
                pass
    try:
        self_info = db.get_self_info()
        my_id = self_info.get("username") or self_info.get("wxid", "")
        if my_id:
            _self_wxid = str(my_id)
            nick[my_id] = self_info.get("nick_name") or self_info.get("nickname") or my_id
    except Exception:
        pass
    _nick_map = nick


def collect_once(db, state: dict[str, Any], *, full_sweep: bool,
                 whitelist: list[str] | None = None) -> list[dict[str, Any]]:
    """只读拉取各会话新消息（按 sort_seq 水位）。

    whitelist：面板配置热重载的会话白名单（空列表 = 全部）；None 时退回
    COLLECT_CHATS 环境变量。预筛：session.db 的 last_timestamp 没变的会话
    直接跳过消息查询，500 个会话不再每轮全查。全量扫描每 FULL_SWEEP_EVERY
    轮兜底一次，防止极端情况下 session 表字段异常导致漏读。last_time 为空
    的会话永不跳过（宁可多查不可漏读）。
    """
    wl = ALLOW_CHATS if whitelist is None else set(whitelist)
    out: list[dict[str, Any]] = []
    seq_map: dict[str, int] = state.setdefault("seq", {})
    sess_time: dict[str, Any] = state.setdefault("session_last_time", {})

    sessions = db.get_sessions(limit=500)
    for s in sessions:
        user = s.get("user") or s.get("username") or s.get("wxid") or ""
        if not user:
            continue
        if wl and user not in wl:
            continue
        last_time = s.get("last_time") or 0
        if not full_sweep and last_time and sess_time.get(user) == last_time:
            continue  # 会话无动静，跳过消息查询
        since = int(seq_map.get(user, 0))
        try:
            msgs = db.get_new_messages(user, since_seq=since, limit=BATCH_LIMIT)
        except Exception as e:
            print(f"[warn] 读取 {user} 失败: {e}", file=sys.stderr)
            continue
        for m in msgs:
            m = dict(m)
            m["user"] = user
            m["user_name"] = _nick_map.get(user, user)
            m["is_self"] = 1 if (_self_wxid and m.get("sender_username") == _self_wxid) else 0
            sid = str(m.get("sender_username", ""))
            if sid in _nick_map:
                m["sender_name"] = _nick_map[sid]
            out.append(m)
            seq = int(m.get("sort_seq", 0))
            if seq > seq_map.get(user, 0):
                seq_map[user] = seq
        sess_time[user] = last_time
    return out


def push(messages: list[dict[str, Any]]) -> bool:
    if requests is None:
        print("[error] 需要 requests: pip install requests", file=sys.stderr)
        return False
    headers = {"Content-Type": "application/json"}
    if BRIDGE_TOKEN:
        headers["Authorization"] = f"Bearer {BRIDGE_TOKEN}"
    try:
        r = requests.post(f"{BRIDGE_URL}/api/ingest", json={"messages": messages, "source": "host-collector"}, headers=headers, timeout=30)
        r.raise_for_status()
        print(f"[ok] 推送 {len(messages)} 条 -> {r.json()}")
        return True
    except Exception as e:
        print(f"[error] 推送失败: {e}", file=sys.stderr)
        return False


def run_loop(db, state: dict[str, Any], deliver, *,
             dry_run: bool = False, once: bool = False,
             force_full: bool = False, config_fn=None) -> None:
    """采集主循环（可复用：HTTP 推送模式与一体化直存模式共用）。

    deliver(msgs) -> bool：交付函数。HTTP 模式传 push()，一体化模式传
    桥的 ingest_messages 包装；返回 False 视为失败，水位回滚下轮重推。

    config_fn() -> dict|None：每轮向桥拉取运行配置（面板 /api/config 可改
    会话白名单，保存即热重载）；拉取失败沿用 COLLECT_CHATS 环境变量。

    失败策略（不静默）：
    - 普通异常：每轮打印完整错误，固定间隔重试；
    - 密钥缺失（微信未登录/新库未提取）：打印节流 + 间隔退避（10s→60s 封顶），
      每 5 轮失败重建一次 WeChatDB——重建会重走「缓存→内存扫描」，
      微信一登录密钥即自愈，无需手动重启。
    """
    poll = 0
    consec_key_fail = 0
    REBUILD_EVERY = 5
    while True:
        poll += 1
        delay = POLL_INTERVAL
        try:
            full_sweep = force_full or (poll % FULL_SWEEP_EVERY == 0)
            wl = None
            if config_fn is not None:
                try:
                    cfg = config_fn() or {}
                    wl = cfg.get("whitelist")
                except Exception:
                    wl = None  # 配置拉取失败 → 沿用环境变量白名单，不打断采集
            # 快照：collect_once 会就地推进水位，推送失败 / dry-run 时整体回滚，
            # 保证「不丢消息」语义——成功才提交，失败下轮重推
            before = copy.deepcopy(state)
            msgs = collect_once(db, state, full_sweep=full_sweep, whitelist=wl)
            consec_key_fail = 0
            if msgs:
                print(f"[info] 拉取 {len(msgs)} 条新消息")
                if dry_run:
                    for m in msgs[-5:]:
                        print(json.dumps(m, ensure_ascii=False))
                    state.clear()
                    state.update(before)  # dry-run 不落盘：磁盘水位不变，--once 可重推同一批
                elif deliver(msgs):
                    save_state(state)     # 只有交付成功才提交水位
                else:
                    state.clear()
                    state.update(before)
                    print("[warn] 推送失败，水位已回滚，下轮重推", file=sys.stderr)
            elif not once:
                print("[info] 无新消息", flush=True)
        except KeyboardInterrupt:
            print("\n[info] 已停止")
            break
        except Exception as e:
            msg = str(e)
            key_missing = ("无可用密钥" in msg) or ("未检测到 Weixin.exe" in msg)
            if key_missing:
                consec_key_fail += 1
                delay = min(POLL_INTERVAL * max(1, consec_key_fail), 60)
                if consec_key_fail == 1 or consec_key_fail % 30 == 0:
                    print(f"[error] {msg}", file=sys.stderr)
                    print(f"[info] 等待微信登录后自愈（第 {consec_key_fail} 次失败，"
                          f"下次重试 {delay}s 后）", file=sys.stderr)
                if consec_key_fail % REBUILD_EVERY == 0:
                    print("[info] 尝试重建 WeChatDB（若微信已登录即恢复密钥）", file=sys.stderr)
                    try:
                        db = build_db()
                        print("[ok] WeChatDB 已重建", file=sys.stderr)
                    except Exception as be:
                        print(f"[warn] 重建失败: {be}", file=sys.stderr)
            else:
                print(f"[error] 采集异常: {e}", file=sys.stderr)
        if once:
            break
        time.sleep(delay)


def _config_fetcher():
    """HTTP 模式：每轮向桥拉运行配置（白名单热重载）；失败返回 None 沿用环境变量。"""
    if requests is None:
        return None
    try:
        headers = {"Authorization": f"Bearer {BRIDGE_TOKEN}"} if BRIDGE_TOKEN else {}
        r = requests.get(f"{BRIDGE_URL}/api/config", headers=headers, timeout=5)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None


def main() -> None:
    ap = argparse.ArgumentParser(description="微信只读采集器（仅 DB 读取）")
    ap.add_argument("--once", action="store_true", help="只拉取一次后退出")
    ap.add_argument("--dry-run", action="store_true", help="只打印到 stdout，不推送、不推进水位")
    ap.add_argument("--force-full", action="store_true", help="本轮忽略增量预筛，全量扫描所有会话")
    args = ap.parse_args()

    # 红线 2 必须最先安装：后续任何 import（含 build_db 里的 wechatauto.*）都受其约束
    install_import_guard()

    state = load_state()
    print(f"[info] 状态文件: {STATE_PATH}")
    print(f"[info] 桥服务: {BRIDGE_URL}" + ("（Bearer 鉴权已启用）" if BRIDGE_TOKEN else "（未设 BRIDGE_TOKEN，请确保仅回环访问）"))
    if ALLOW_CHATS:
        print(f"[info] 会话白名单: {len(ALLOW_CHATS)} 个（面板 /api/config 保存即热重载）")
    print("[info] 只读模式：仅调用 wechatauto.db 读库 API")

    db = build_db()
    assert_readonly_modules()
    run_loop(db, state, deliver=push, config_fn=_config_fetcher,
             dry_run=args.dry_run, once=args.once, force_full=args.force_full)


if __name__ == "__main__":
    main()
