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
  SESSION_DISCOVERY    会话发现开关（默认开；0 = 不向桥上报会话元数据）
  WAL_MERGE_FIX        快照 WAL 合并修正（默认开；0 = 用库里原始实现）
  WECHAT_ACCOUNT       账号目录名（如 wxid_xxx_124a）。**多账号机器务必显式指定**：
                       不指定时库按「最近修改的 .db」挑选，运行中读失败还会静默
                       切到另一个账号——两个号的会话会混进同一条投递链路。
                       指定后：启动即校验，运行期被切换则告警并重建，不回退。
                       一体化模式（run_all.py）也可在其同目录放 account.txt，
                       一行账号目录名（# 开头为注释），效果相同；环境变量优先。
                       水位文件带账号标记：换号后自动清空重种，不会把上一个号的起点套到新号上。
  SEED_ON_FIRST_RUN    无水位会话的种子（默认开）：以「当前最新」为起点，不回灌历史。
                       0 = 旧行为，从最老的消息逐轮追到最新（白名单为空时=全部聊天）。

WAL 合并修正（默认开）：包里 `_merge_wal()` 会改写 page 1 的「数据库页数」字段，
而 WCDB 故意不维护该字段（message_0.db 写的是 24，文件实际 7680 页），改了会让
SQLite 全库校验失败 → 被判定「WAL 合并失败」→ 退回仅主库快照（缺最新消息）。
修正后不再改写该字段，并按需重试失败快照，详见 collector/wal_snapshot_fix.py。

会话发现：每轮把全部会话的元数据（会话 ID / 昵称 / 最近活跃时间）上报给桥，
供面板「设置 → 会话白名单」勾选新增采集。只含元数据，不含任何消息内容。
"""
from __future__ import annotations

import argparse
import json
import os
import re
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
# 会话发现（默认开）：上报全部会话元数据给桥，面板即可勾选未采集的会话
SESSION_DISCOVERY = os.getenv("SESSION_DISCOVERY", "1").strip().lower() not in ("0", "false", "off")
# 快照 WAL 合并修正（默认开）：不加这层的话，微信在后台时常「几轮都收不到新消息」
WAL_MERGE_FIX = os.getenv("WAL_MERGE_FIX", "1").strip().lower() not in ("0", "false", "off")
# 账号目录名（留空 = 交给库按最近修改的 .db 自动挑；多账号机器建议显式指定）
WECHAT_ACCOUNT = os.getenv("WECHAT_ACCOUNT", "").strip()
# 首轮/新会话的水位种子（默认开）：无水位时以「当前最新」为起点，不回灌历史。
# 关闭（0）则恢复旧行为：从最老的消息逐轮追到最新，等于把历史全部推出去。
SEED_ON_FIRST_RUN = os.getenv("SEED_ON_FIRST_RUN", "1").strip().lower() not in ("0", "false", "off")
# server_id 补丁（默认开）：库查了 server_id 却没放进返回字典，source_id 需要它
MSG_ROW_FIX = os.getenv("MSG_ROW_FIX", "1").strip().lower() not in ("0", "false", "off")

# 采集器运行状态（真心跳 + 密钥读取统计，随每轮上报给桥）
_STARTED_AT = int(time.time())       # 进程启动时间
_KEY_READ_COUNT = 0                  # 密钥提取累计次数（= WeChatDB 构建次数）
_KEY_LAST_AT = 0                     # 最近一次密钥提取时间戳
# 本轮种过水位的会话：种完必须落盘，否则下次启动会重种 = 把停机期间的新消息跳过
_SEEDED: set[str] = set()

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

    每次构建 = 一次密钥提取尝试（缓存 → 内存被动扫描，只读不注入），
    记入 _KEY_READ_COUNT / _KEY_LAST_AT 供面板统计展示。
    """
    global _KEY_READ_COUNT, _KEY_LAST_AT
    _KEY_READ_COUNT += 1
    _KEY_LAST_AT = int(time.time())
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

    # 快照 WAL 合并修正：只替换 _merge_wal（纯读侧，只作用于我们自己的解密副本）
    if WAL_MERGE_FIX:
        try:
            import wal_snapshot_fix
            info = wal_snapshot_fix.install(db_mod)
            print(f"[pass] WAL 快照修正已安装（不改 page1 页数头）: {info}")
        except Exception as e:
            print(f"[warn] WAL 快照修正安装失败，继续用库原始逻辑: {e}", file=sys.stderr)

    db_dir = os.getenv("WECHAT_DB_DIR", "").strip() or None

    # server_id 补丁：库的 SELECT 带了 server_id，但组装返回字典时丢掉了。
    # source_id 想用服务端 ID（跨账号/跨重装稳定）就得把它补回来，纯读侧改动。
    if MSG_ROW_FIX:
        try:
            import msg_row_fix
            print(f"[pass] {msg_row_fix.install(db_mod)}")
        except Exception as e:
            print(f"[warn] server_id 补丁安装失败（source_id 退回 local- 前缀）: {e}",
                  file=sys.stderr)

    try:
        db = db_mod.WeChatDB(db_dir=db_dir, account=WECHAT_ACCOUNT or None)
    except RuntimeError as e:
        raise SystemExit(
            f"[error] {e}\n"
            "请先登录 Windows 微信 4.x（需存在 xwechat_files/<账号>/db_storage/）。\n"
            "如数据目录非默认位置，可设置环境变量 WECHAT_DB_DIR 指向 xwechat_files 根目录。\n"
            "多账号机器请设 WECHAT_ACCOUNT=<账号目录名>，避免自动挑到另一个号。"
        ) from e

    # 显式指定账号却没生效 → 直接退出。宁可起不来，也不要把另一个小号的聊天推出去。
    actual = getattr(db, "account", "") or "?"
    if WECHAT_ACCOUNT and actual != WECHAT_ACCOUNT:
        raise SystemExit(
            f"[error] 指定账号 {WECHAT_ACCOUNT} 未生效（库实际选中 {actual}）。\n"
            f"请确认 {WECHAT_ACCOUNT} 目录下有 db_storage，且该账号已登录。"
        )
    if WECHAT_ACCOUNT:
        # 目录名写错也要挡住：库对不存在的账号名不报错，只是「零个库文件」——
        # 上面那条校验会原样通过，采集器看起来在跑（心跳正常），却永远收不到消息。
        acct_dir = str(getattr(db, "account_dir", "") or "")
        reason = ("目录不存在" if not os.path.isdir(acct_dir)
                  else "目录下没有数据库文件" if not getattr(db, "_db_files", None) else "")
        if reason:
            try:
                known = [os.path.basename(p) for p in db_mod._find_account_dirs(db.db_dir)]
            except Exception:
                known = []
            raise SystemExit(
                f"[error] 指定的账号目录 {WECHAT_ACCOUNT} {reason}。\n"
                f"路径：{acct_dir}\n"
                f"本机的账号目录：{'、'.join(known) or '（未发现）'}\n"
                "请核对 account.txt / WECHAT_ACCOUNT 里的目录名（注意结尾的 4 位后缀）。"
            )
    print(f"[info] 采集账号: {actual}" + ("（WECHAT_ACCOUNT 指定）" if WECHAT_ACCOUNT else "（自动选择）"))
    if not WECHAT_ACCOUNT:
        # 没固定账号：把本机的账号目录列出来。只有一个时自动选择是可靠的；有多个时
        # 「挑错了也读得通」（两个号都有密钥缓存时尤其如此），必须让人看一眼选中的是谁。
        try:
            others = [os.path.basename(p) for p in db_mod._find_account_dirs(db.db_dir)]
        except Exception:
            others = []
        if len(others) > 1:
            print(f"[warn] 本机有 {len(others)} 个账号目录且未指定账号，已自动选中 {actual}。"
                  f"若不是要采集的号：在 run_all.py 同目录新建 account.txt，"
                  f"写入账号目录名后重启。全部账号目录：{'、'.join(others)}", flush=True)
    return db


# ---------------------------------------------------------------------------
# 昵称映射（内存缓存，按 NICK_REFRESH_EVERY 轮刷新，避免每轮重查 contact 库）
# ---------------------------------------------------------------------------
_nick_map: dict[str, str] = {}
# 群成员昵称缓存：_nick_map 只含「有独立会话的人」，群友不在里面，
# 不现查的话入池的 sender 是空串（分析端无法归属发言人）。
# 只读 get_nickname，且每个发言人只查一次。
_sender_nick_cache: dict[str, str] = {}
_SENDER_NICK_MAX = 5000
_self_wxid: str = ""
_account_tag: str = ""            # 账号指纹（wxid 后 4 位），source / source_id 用
_last_sessions_meta: list[dict[str, Any]] = []  # 上一轮全量会话快照（会话发现用）
_nick_poll = 0


def account_tag(db) -> str:
    """账号指纹：取 wxid 后 4 位（不足以还原 wxid），供 source / source_id 区分账号。

    两个号的本地库同名（message_0.db）、local_id 都从 1 起，若不带账号维度，
    投给 familysql 的 source_id 会一模一样，单键去重时后到的被静默丢弃。
    取到后缓存，避免刷昵称失败时每轮抖动。
    """
    global _account_tag
    if _account_tag:
        return _account_tag
    wxid = _self_wxid or re.sub(r"_\w{4}$", "", getattr(db, "account", "") or "")
    if wxid:
        _account_tag = wxid[-4:]
    return _account_tag


def sender_nick(db, sid: str) -> str:
    """按发言人 wxid 取昵称：先查会话昵称表，再查联系人库并缓存。

    _nick_map 来自 get_sessions()，只有「有独立会话的人」；群里没单独聊过的
    成员不在其中，直接取会让入池消息的 sender 变成空串。
    """
    if not sid:
        return ""
    if sid in _nick_map:
        return _nick_map[sid]
    if sid in _sender_nick_cache:
        return _sender_nick_cache[sid]
    name = ""
    try:
        n = db.get_nickname(sid)
        if n and n != sid:
            name = str(n)
    except Exception:
        pass  # 查不到就留空，不打断采集
    if len(_sender_nick_cache) < _SENDER_NICK_MAX:
        _sender_nick_cache[sid] = name
    return name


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

    whitelist：**采集级**白名单，仅来自 COLLECT_CHATS 环境变量（部署级
    显式门控，默认空 = 全部会话）。面板的推送白名单不再传入这里——
    它只在桥入库时决定是否推送 familysql（推送开关语义）。预筛：session.db
    的 last_timestamp 没变的会话直接跳过消息查询，500 个会话不再每轮全查。
    全量扫描每 FULL_SWEEP_EVERY 轮兜底一次，防止极端情况下 session 表字段
    异常导致漏读。last_time 为空的会话永不跳过（宁可多查不可漏读）。
    """
    wl = ALLOW_CHATS if whitelist is None else set(whitelist)
    out: list[dict[str, Any]] = []
    seq_map: dict[str, int] = state.setdefault("seq", {})
    sess_time: dict[str, Any] = state.setdefault("session_last_time", {})

    global _nick_poll, _last_sessions_meta
    _nick_poll += 1
    sessions = db.get_sessions(limit=500)
    # 昵称映射按 NICK_REFRESH_EVERY 轮刷新（首轮必刷）：覆盖全部会话，
    # 供消息 user_name 解析与会话发现展示昵称
    if _nick_poll % NICK_REFRESH_EVERY == 1:
        try:
            refresh_nick_map(db, sessions)
        except Exception:
            pass  # 昵称失败不影响采集，user_name 退回会话 ID
    tag = account_tag(db)
    meta: list[dict[str, Any]] = []
    for s in sessions:
        user = s.get("user") or s.get("username") or s.get("wxid") or ""
        if not user:
            continue
        last_time = s.get("last_time") or 0
        name = _nick_map.get(user, user)
        meta.append({"user": user, "name": name, "last_time": last_time})
        # 白名单：username 或显示名命中都算（对齐 master 的 chat_allowlist 语义，
        # 否则从 master 管理台拷过来的白名单全是显示名，一条都匹配不上）
        if wl and user not in wl and name not in wl:
            continue
        if not full_sweep and last_time and sess_time.get(user) == last_time:
            continue  # 会话无动静，跳过消息查询
        since = int(seq_map.get(user, 0))
        if since <= 0 and SEED_ON_FIRST_RUN:
            # 该会话还没有水位（新部署 / 新勾选的会话）：以「当前最新」为起点，
            # 不回灌历史。不回灌是隐私要求——白名单为空时那等于把全部聊天推出去。
            # SEED_ON_FIRST_RUN=0 恢复旧行为（从最老的消息一路追到最新）。
            try:
                latest = db.get_messages(user, limit=1)
                base = int(latest[0].get("sort_seq") or 0) if latest else 0
                if base:
                    seq_map[user] = base
                    since = base
                    _SEEDED.add(user)
                    print(f"[info] 会话 {user} 无水位，以当前最新 sort_seq={base} 为起点"
                          f"（不回灌历史；SEED_ON_FIRST_RUN=0 可关）", flush=True)
            except Exception as e:
                print(f"[warn] 会话 {user} 取最新水位失败，退回从 0 开始: {e}", file=sys.stderr)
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
            if tag:
                # 账号维度随消息走：桥据此拼 source / source_id（两个号不互撞）
                m["account_tag"] = tag
            sid = str(m.get("sender_username", ""))
            nm = sender_nick(db, sid) if sid else ""
            if nm:
                m["sender_name"] = nm
            out.append(m)
            seq = int(m.get("sort_seq", 0))
            if seq > seq_map.get(user, 0):
                seq_map[user] = seq
        # 突发积压：单批拉满说明该会话可能还有没取完的消息。此时不更新预筛水位
        # （sess_time），下一轮会继续查它，而不是等到每 30 轮的全量扫描。
        if len(msgs) < BATCH_LIMIT:
            sess_time[user] = last_time
    _last_sessions_meta = meta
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


def _snapshot_state(state: dict[str, Any]) -> dict[str, Any]:
    """水位浅快照：等价于 copy.deepcopy(state) 但省去递归。

    state 结构固定为两层扁平：顶层只有 `seq` / `session_last_time` 两个
    dict（value 均为标量 int/str）与 `_account` 标量。collect_once 只就地改
    这两个子 dict 的顶层 value、不动更深层（没有更深层），所以浅拷贝这两个
    子 dict 即能完整还原；顶层键集合单独记录，以还原首次 setdefault 新增的键。
    """
    return {
        "seq": dict(state.get("seq") or {}),
        "session_last_time": dict(state.get("session_last_time") or {}),
        "keys": set(state.keys()),
        "account": state.get("_account"),
    }


def _restore_state(state: dict[str, Any], snap: dict[str, Any]) -> None:
    """用 _snapshot_state 的快照精确还原 state（回滚）。"""
    state.clear()
    # seq 原来就存在才还原（空 state 回滚后不应残留空 seq）
    if "seq" in snap["keys"] or snap["seq"]:
        state["seq"] = snap["seq"]
    # session_last_time 若原来不存在，回滚时也不该留一个空 dict（保持「严格还原」）
    if "session_last_time" in snap["keys"] or snap["session_last_time"]:
        state["session_last_time"] = snap["session_last_time"]
    # _account 若原来不存在，回滚时也不该残留
    if "_account" in snap["keys"] and snap["account"] is not None:
        state["_account"] = snap["account"]


def run_loop(db, state: dict[str, Any], deliver, *,
             dry_run: bool = False, once: bool = False,
             force_full: bool = False, config_fn=None,
             sessions_fn=None, stop_event=None) -> None:
    """采集主循环（可复用：HTTP 推送模式与一体化直存模式共用）。

    deliver(msgs) -> bool：交付函数。HTTP 模式传 push()，一体化模式传
    桥的 ingest_messages 包装；返回 False 视为失败，水位回滚下轮重推。

    config_fn() -> dict|None：每轮向桥拉取运行配置（仅用于 poll_interval
    热重载；面板白名单已改为推送开关语义，在桥入库时判定，不再过滤采集）。

    sessions_fn(meta, status) -> None：每轮上报会话元数据（会话发现，供面板
    勾选白名单）+ 采集器运行状态（真心跳、密钥提取统计）；失败仅告警，
    不影响消息采集。SESSION_DISCOVERY=0 可整体关闭。

    stop_event：threading.Event（可选）。一体化模式优雅停止用——置位后本轮
    sleep 立即返回并退出循环（配合 /api/shutdown 的 flush→hook→set）。不传则
    行为与改造前完全一致。

    失败策略（不静默）：
    - 普通异常：每轮打印完整错误，固定间隔重试；
    - 密钥缺失（微信未登录/新库未提取）：打印节流 + 间隔退避（10s→60s 封顶），
      每 5 轮失败重建一次 WeChatDB——重建会重走「缓存→内存扫描」，
      微信一登录密钥即自愈，无需手动重启。
    """
    poll = 0
    consec_key_fail = 0
    account_mismatch = 0
    expected_account = getattr(db, "account", "") or ""
    if expected_account:
        # 水位按账号隔离。state.json 在用户目录、与账号无关：换号登录后，上一个号留下的
        # 水位会按会话 ID（文件传输助手、两个号共同的联系人…）直接套到新号上——这些会话
        # 的起点不是为本号算的。标记不是当前账号就清空重种（SEED_ON_FIRST_RUN：以当前最新
        # 为起点，不回灌历史）。升级前写的旧水位没有标记，同样重种一次。
        if state.get("_account") != expected_account:
            if state.get("seq") or state.get("_account"):
                # 全新的空水位不算「换号」，不出声
                print(f"[info] 水位文件不属于当前账号（{state.get('_account') or '无标记'} → "
                      f"{expected_account}），已清空并以当前最新为起点重新种水位", flush=True)
            state.clear()
        state["_account"] = expected_account
    REBUILD_EVERY = 5
    while True:
        poll += 1
        delay = POLL_INTERVAL

        # 账号被库静默切换（读失败时库内部 _try_other_accounts）：本轮直接不采集。
        # 切了还照跑，会把另一个小号的会话混进同一 source 投出去——比少采一轮严重得多。
        cur_account = getattr(db, "account", "") or ""
        if expected_account and cur_account != expected_account:
            account_mismatch += 1
            print(f"[error] 采集账号被切换：期望 {expected_account}，实际 {cur_account}，"
                  f"本轮不采集（第 {account_mismatch} 次）", file=sys.stderr)
            if account_mismatch % 3 == 1:
                try:
                    db2 = build_db()
                    if getattr(db2, "account", "") == expected_account:
                        db = db2
                        print("[ok] 已重建 WeChatDB，账号恢复", file=sys.stderr)
                except Exception as be:
                    print(f"[warn] 重建 WeChatDB 失败: {be}", file=sys.stderr)
            if account_mismatch >= 30:
                raise SystemExit(
                    "[error] 账号持续被切换，已停止采集。"
                    "请设置 WECHAT_ACCOUNT=<账号目录名> 固定账号后重启。")
            if stop_event is not None:
                if stop_event.wait(delay):
                    print("[info] 收到停止信号，采集循环退出", flush=True)
                    break
            else:
                time.sleep(delay)
            continue
        account_mismatch = 0

        before = None   # 本轮水位快照：未成功提交前一律可回滚
        try:
            full_sweep = force_full or (poll % FULL_SWEEP_EVERY == 0)
            # 白名单语义 v2（推送开关）：白名单只决定「是否推送 familysql」，
            # 不再过滤采集——未勾选的会话照常采集进面板，推送门在桥入库时判定
            # （app._init_delivery）。采集级白名单只剩 COLLECT_CHATS 环境变量
            # （部署级显式门控）。这里只保留 poll_interval 热重载。
            if config_fn is not None:
                try:
                    cfg = config_fn() or {}
                    # 轮询间隔热重载（面板可调，5-600）；无效值沿用环境变量
                    # 下限 5 秒是安全边界：库有变动时每轮要重建约 30MB 快照，
                    # 再小会与微信自身写盘抢 I/O
                    try:
                        pi = int(cfg.get("poll_interval") or 0)
                        if 5 <= pi <= 600:
                            delay = pi
                    except (TypeError, ValueError):
                        pass
                except Exception:
                    pass  # 配置拉取失败只影响间隔热重载，不影响采集
            # 快照：collect_once 会就地推进水位，推送失败 / dry-run 时整体回滚，
            # 保证「不丢消息」语义——成功才提交，失败下轮重推。
            # 用浅快照替代 deepcopy：state 是两层扁平结构，浅拷贝两个子 dict 即等价。
            before = _snapshot_state(state)
            # 上次若有快照「WAL 合并失败」，清掉其 WAL 签名让本轮重试合并。
            # 不清的话库会认为 WAL 没变、一直复用缺最新消息的旧快照（本次实测的
            # 「微信在后台时几轮收不到」就是这个）；每 3 轮重试一次，避免持续失败时空转。
            if WAL_MERGE_FIX and poll % 3 == 1:
                try:
                    import wal_snapshot_fix
                    n_fix = wal_snapshot_fix.reset_failed_stamps(db.workdir)
                    if n_fix:
                        print(f"[info] 重试 {n_fix} 个上次合并失败的快照", flush=True)
                except Exception:
                    pass
            msgs = collect_once(db, state, full_sweep=full_sweep)
            consec_key_fail = 0
            # 真心跳 + 会话发现：每轮上报运行状态与全量会话元数据（无消息内容），
            # 失败不打断采集
            if sessions_fn is not None:
                status = {
                    "pid": os.getpid(),
                    "started_at": _STARTED_AT,
                    "key_reads": _KEY_READ_COUNT,
                    "last_key_read_at": _KEY_LAST_AT,
                    "round": poll,
                }
                # 密钥缓存「存活」时间：按缓存**载荷**（解密后的密钥内容）哈希判断，
                # 而不是文件 mtime 或原始文件字节——启动时的校验流程会原样重写
                # 缓存（内容不变），且 DPAPI 加密每次写都带随机熵，两者都恒变。
                # 载荷哈希变了 = 密钥真的换了（微信重登后重新提取），此时才刷新
                # 记录时间并落盘 state。
                try:
                    import hashlib
                    kf = getattr(db, "keys_file", "")
                    dbm = sys.modules.get("wechatauto.db")
                    if kf and os.path.exists(kf) and dbm is not None:
                        payload = dbm._unprotect_key_cache(open(kf, "rb").read())
                        if payload:
                            h = hashlib.sha256(payload).hexdigest()
                            prev = state.get("key_cache") or {}
                            if prev.get("hash") != h:
                                state["key_cache"] = {"hash": h,
                                                      "at": int(os.path.getmtime(kf))}
                                try:
                                    save_state(state)
                                except Exception:
                                    pass
                            status["key_cache_at"] = (state.get("key_cache") or {}).get("at")
                    status["key_ok"] = len(getattr(db, "_keys", {}) or {})
                    status["key_total"] = len(getattr(db, "_db_files", []) or [])
                except Exception:
                    pass
                try:
                    sessions_fn(_last_sessions_meta, status)
                except Exception as e:
                    print(f"[warn] 采集器状态/会话元数据上报失败（不影响消息采集）: {e}",
                          file=sys.stderr)
            if msgs:
                print(f"[info] 拉取 {len(msgs)} 条新消息")
                if dry_run:
                    for m in msgs[-5:]:
                        print(json.dumps(m, ensure_ascii=False))
                    _restore_state(state, before)  # dry-run 不落盘：磁盘水位不变，--once 可重推同一批
                else:
                    # 交付可能「返回 False」也可能「抛异常」（磁盘满、写库失败、连接中断）。
                    # 两种都必须回滚水位——否则 seq 已推进、消息永久补不回来。
                    ok = False
                    try:
                        ok = bool(deliver(msgs))
                    except Exception as de:
                        print(f"[error] 交付异常: {de}", file=sys.stderr)
                    if ok:
                        save_state(state)     # 只有交付成功才提交水位
                        _SEEDED.clear()
                    else:
                        _restore_state(state, before)
                        print("[warn] 推送失败，水位已回滚，下轮重推", file=sys.stderr)
            elif _SEEDED and not dry_run:
                # 本轮只种了水位、没有新消息：种子本身也要落盘。
                # 否则每次启动都是「无水位」→ 重种到当时最新 → 停机期间的新消息被永久跳过，
                # SEED_ON_FIRST_RUN 从「只种一次」退化成「每次启动都重置」。
                save_state(state)
                _SEEDED.clear()
                print("[info] 水位种子已落盘（本轮无新消息）", flush=True)
            elif not once:
                print("[info] 无新消息", flush=True)
        except KeyboardInterrupt:
            print("\n[info] 已停止")
            break
        except Exception as e:
            # 本轮无论在哪一步炸掉，内存里的水位都可能已被就地推进（collect_once
            # 边读边推进）；未提交就回滚，否则这些消息下轮会被水位跳过、永远补不回。
            if before is not None:
                _restore_state(state, before)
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
        if stop_event is not None:
            if stop_event.wait(delay):
                print("[info] 收到停止信号，采集循环退出", flush=True)
                break
        else:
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


def push_sessions(sessions: list[dict[str, Any]], status: dict[str, Any] | None = None) -> None:
    """HTTP 模式：上报会话元数据 + 运行状态给桥 /api/sessions。"""
    if requests is None:
        return
    headers = {"Content-Type": "application/json"}
    if BRIDGE_TOKEN:
        headers["Authorization"] = f"Bearer {BRIDGE_TOKEN}"
    r = requests.post(f"{BRIDGE_URL}/api/sessions",
                      json={"sessions": sessions, "status": status or {}},
                      headers=headers, timeout=10)
    r.raise_for_status()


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
        print(f"[info] 采集白名单（COLLECT_CHATS 环境变量）: {len(ALLOW_CHATS)} 个；"
              f"面板白名单为推送开关（不勾的会话照常采集，只是不推送）")
    print("[info] 只读模式：仅调用 wechatauto.db 读库 API")

    db = build_db()
    assert_readonly_modules()
    run_loop(db, state, deliver=push, config_fn=_config_fetcher,
             sessions_fn=push_sessions if SESSION_DISCOVERY else None,
             dry_run=args.dry_run, once=args.once, force_full=args.force_full)


if __name__ == "__main__":
    main()
