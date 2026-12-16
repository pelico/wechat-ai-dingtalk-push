"""桥接服务：接收宿主机采集器推送的微信消息，提供 HTTP API 与前端展示。

部署约束：本服务运行在 Docker 容器内，不接触微信进程内存；
只读采集在宿主机完成（collector/host_collector.py），通过 HTTP 推送到本服务。

鉴权：设置 BRIDGE_TOKEN 后，除 /api/health 与静态页面外的全部接口（含 GET）
都要求 `Authorization: Bearer <token>`——消息内容属于隐私，读接口不能裸奔。
"""
from __future__ import annotations

import atexit
import hashlib
import json
import os
import secrets
import threading
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Header, Request
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DATA_DIR = Path(os.getenv("BRIDGE_DATA_DIR", "/app/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
STORE_PATH = DATA_DIR / "messages.json"
SESSIONS_PATH = DATA_DIR / "sessions.json"
MAX_MESSAGES = int(os.getenv("BRIDGE_MAX_MESSAGES", "2000"))
# 聊天内容明文落盘开关：messages.json 含完整聊天记录，介意可设 0 改成纯内存
# （重启后历史清空，面板只保留本次运行收到的消息）
PERSIST = os.getenv("BRIDGE_PERSIST", "1").strip().lower() not in ("0", "false", "off")


def _is_loopback(host: str) -> bool:
    return host in ("127.0.0.1", "localhost", "::1")


BRIDGE_HOST = os.getenv("BRIDGE_HOST", "127.0.0.1").strip() or "127.0.0.1"
TOKEN = os.getenv("BRIDGE_TOKEN", "").strip() or None

# 非回环监听 + 没配 token = 消息读取对局域网裸奔。自动生成一个并落盘，
# 避免「只改 BRIDGE_HOST 就暴露」；回环场景保持无鉴权，不打断本机面板体验。
if not TOKEN and not _is_loopback(BRIDGE_HOST) \
        and os.getenv("BRIDGE_TOKEN_DISABLE", "") != "1":
    token_file = DATA_DIR / "bridge_token.txt"
    try:
        TOKEN = token_file.read_text(encoding="utf-8").strip() or None
    except OSError:
        TOKEN = None
    if not TOKEN:
        TOKEN = secrets.token_urlsafe(32)
        token_file.write_text(TOKEN, encoding="utf-8")
        try:
            os.chmod(token_file, 0o600)
        except OSError:
            pass
    print(f"[warn] 监听 {BRIDGE_HOST} 且未设 BRIDGE_TOKEN：已自动生成并写入 {token_file}\n"
          "       面板首次访问需在弹窗填入该 token，或改用 BRIDGE_TOKEN 环境变量（BRIDGE_TOKEN_DISABLE=1 可关闭此保护）",
          flush=True)

app = FastAPI(title="WeChat read-only bridge")

if not TOKEN:
    print("[warn] 未设置 BRIDGE_TOKEN：全部接口无鉴权（含消息读取）。"
          "请务必通过 docker-compose 的 127.0.0.1 端口映射仅在本机回环访问。",
          flush=True)

_lock = threading.Lock()
_messages: deque[dict[str, Any]] = deque(maxlen=MAX_MESSAGES)
_seen: set[str] = set()
_by_key: dict[str, dict[str, Any]] = {}  # 去重键 → 消息 dict（与 _messages 同步增删）
_last_ingest_at: int = 0  # 采集器最近一次成功推送的时间（心跳）
_messages_rev = 0                 # 内容或投递状态变化才递增，供 If-None-Match 短路
_chats_rev = 0                    # 消息聚合、会话元数据或分流配置变化时递增


def _key(m: dict[str, Any]) -> str:
    """去重键：服务端 ID 优先（跨账号/跨重装/跨分片唯一）。

    原实现用 `shard:user:sort_seq`，而 sort_seq 是毫秒级时间戳，
    同一会话同毫秒多条会算出相同的键 → 后到的被静默跳过。
    """
    sid = m.get("server_id")
    if sid:
        return f"srv:{sid}"
    lid = m.get("local_id")
    if lid:
        return f"{m.get('shard', '')}:{m.get('user', '')}:l{lid}"
    return f"{m.get('shard', '')}:{m.get('user', '')}:s{m.get('sort_seq', '')}"


def _load() -> None:
    global _messages, _seen, _by_key, _last_ingest_at
    if not PERSIST:
        return
    if STORE_PATH.exists():
        try:
            data = json.loads(STORE_PATH.read_text(encoding="utf-8"))
            if isinstance(data, list):
                for m in data:
                    k = _key(m)
                    if k not in _seen:
                        _seen.add(k)
                        _messages.append(m)
                        ra = m.get("received_at")
                        if isinstance(ra, int) and ra > _last_ingest_at:
                            _last_ingest_at = ra
        except Exception:
            pass
    # _seen 必须与窗口内容严格一致：deque 满了会丢弃最旧的，对应 key 也要淘汰，
    # 否则常驻进程的 _seen 只增不减（每天约 +5000 个 key，一年上百 MB）。
    # _by_key 与 _seen 同样重建，保证「key → 消息」映射与窗口一致。
    _seen = {_key(m) for m in _messages}
    _by_key = {_key(m): m for m in _messages}


_persist_dirty = False           # 消息内容变化（入库/清空）→ 需及时落盘
_delivery_dirty = False          # 仅投递状态变化 → 可低频合并落盘
_delivery_since = 0.0            # 投递状态最近一次落盘时间


def _persist_take_locked() -> list[dict[str, Any]] | None:
    """调用方须持有 _lock：复制消息窗口浅快照并重置脏标记，返回快照。

    浅拷贝就够：投递回调只会「整体替换」消息的 delivery 字典，不会在原地
    改嵌套结构，快照与活数据互不干扰。真正费时的序列化+写盘放在
    _persist_write() 锁外做——2000 条整体 dumps 要几十到几百毫秒，拿着
    _lock 做会把面板所有接口一起堵住（采集期间面板「卡」的主因）。
    """
    global _persist_dirty, _delivery_dirty, _delivery_since
    if not PERSIST:
        _persist_dirty = _delivery_dirty = False
        return None
    snap = [dict(m) for m in _messages]
    _persist_dirty = False
    _delivery_dirty = False
    _delivery_since = time.time()
    return snap


def _persist_write(snapshot: list[dict[str, Any]]) -> None:
    """锁外原子写：临时名带进程/线程标识（persist 线程与退出补写并发时，
    固定 .tmp 名会在 Windows 上互撞 WinError 32）。"""
    tmp = STORE_PATH.with_suffix(f".json.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(
        json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(tmp, STORE_PATH)


def _mark_dirty() -> None:
    """消息内容变化（入库/清空）只置脏，由后台线程合并落盘（原来每批都全量重写 1MB 文件）。"""
    global _persist_dirty
    _persist_dirty = True


def _mark_delivery_dirty() -> None:
    """仅投递状态变化（pending→ok/queued/failed）：高频且重启后可重投自愈，
    单独标记、由后台线程按更长的间隔合并落盘，避免每条消息的状态翻转都全量重写 1MB。"""
    global _delivery_dirty
    _delivery_dirty = True


def _flush_on_exit() -> None:
    """退出前把未落盘的脏数据写掉（最多丢几秒）。

    用带超时的抢锁：退出时后台线程可能正卡在写文件上，不能无限等（否则进程挂死）。
    """
    if not _persist_dirty and not _delivery_dirty:
        return
    snap = None
    if _lock.acquire(timeout=2):
        try:
            if _persist_dirty or _delivery_dirty:
                snap = _persist_take_locked()
        except Exception:
            snap = None
        finally:
            _lock.release()
    if snap is not None:
        try:
            _persist_write(snap)
        except Exception:
            pass


atexit.register(_flush_on_exit)


_load()

# ---------------------------------------------------------------------------
# 会话发现：采集器每轮上报全部会话元数据（会话 ID / 昵称 / 最近活跃时间），
# 不含任何消息内容。面板「设置 → 会话白名单」据此展示全部会话，勾选即采集。
# ---------------------------------------------------------------------------
_sessions: dict[str, dict[str, Any]] = {}
_collector_status: dict[str, Any] = {}   # 采集器最近一次运行状态（pid/密钥统计等）
_last_status_at: int = 0                 # 采集器最近一次上报时间（真心跳）


def _sessions_load() -> None:
    global _sessions
    if SESSIONS_PATH.exists():
        try:
            data = json.loads(SESSIONS_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                _sessions = {str(k): v for k, v in data.items() if isinstance(v, dict)}
        except Exception:
            pass  # 损坏文件静默丢弃，下次上报重建


def _sessions_persist_locked() -> None:
    # 调用方须持有 _lock。原子写，避免进程中断留下半截 JSON。
    tmp = SESSIONS_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(_sessions, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, SESSIONS_PATH)


def ingest_sessions(items: list[dict[str, Any]],
                    status: dict[str, Any] | None = None) -> dict[str, Any]:
    """会话发现入库：合并元数据，有变化才落盘（采集器每轮上报，多数轮次无变化）。

    status：采集器运行状态（pid / 启动时间 / 密钥提取统计），每轮覆盖——
    它的存在本身就是采集器的「真心跳」（无论有无新消息，每轮必报）。
    """
    global _collector_status, _last_status_at, _chats_rev
    changed = False
    with _lock:
        if isinstance(status, dict) and status:
            _collector_status = status
            _last_status_at = int(time.time())
        for it in items or []:
            u = str(it.get("user") or "").strip()
            if not u:
                continue
            name = str(it.get("name") or "").strip()
            lt = int(it.get("last_time") or 0)
            cur = _sessions.get(u)
            if cur is None:
                _sessions[u] = {"chat_id": u, "name": name or u,
                                "last_time": lt, "updated_at": int(time.time())}
                changed = True
                continue
            # 昵称合并：已有真实昵称时不被「裸会话 ID」覆盖
            if name and name != u and (not cur.get("name") or cur["name"] == cur["chat_id"]):
                cur["name"] = name
                changed = True
            if lt > int(cur.get("last_time") or 0):
                cur["last_time"] = lt
                changed = True
        if changed:
            _chats_rev += 1
            _sessions_persist_locked()
    return {"ok": True, "sessions": len(_sessions), "changed": changed}


_sessions_load()

# ---------------------------------------------------------------------------
# familysql 资料池投递（与 master 插件同构）：配置热重载 + 缓冲批量 + 落盘重试
# ---------------------------------------------------------------------------
import familysql as fs  # noqa: E402


_DELIVERY_RANK = {"failed": 4, "queued": 3, "pending": 2, "ok": 1, "skipped": 0, "off": 0}


def _summarize_delivery(targets: dict[str, str]) -> str:
    """多端状态 → 单个汇总状态（前端 chip 仍读 `delivery.familysql`）。

    优先级 failed > queued > pending > ok：一端失败就要让整条消息看起来不正常，
    一端还在排队也不能显示成已投递。
    """
    if not targets:
        return "pending"
    return max(targets.values(), key=lambda s: _DELIVERY_RANK.get(s, 0))


def _on_delivery_status(key: str, target: str, status: str, detail: str) -> None:
    """pusher 线程回调：按 key + 端更新投递状态（内存即时生效，落盘由节流线程负责）。

    消息已滑出窗口、或回调没有实际改变内容时不置脏，避免旧队列重投白白重写整个 JSON。
    """
    global _messages_rev
    label = target or "默认"
    with _lock:
        m = _by_key.get(key)
        if m is None:
            return
        d = m.get("delivery") or {}
        tmap = dict(d.get("targets") or {})
        tmap[label] = status
        if status == "ok":
            done = [k for k, v in tmap.items() if v == "ok"]
            text = "已投递 " + "、".join(done)
        else:
            text = detail
        delivery = {"familysql": _summarize_delivery(tmap),
                    "detail": text[:200], "targets": tmap}
        if delivery == d:
            return
        m["delivery"] = delivery
        _messages_rev += 1
        _mark_delivery_dirty()


def _persist_loop() -> None:
    """统一落盘线程：入库与投递状态都只置脏，这里合并写。

    消息内容变化（_persist_dirty）每 1 秒内落盘；仅投递状态变化
    （_delivery_dirty）按 5 秒间隔合并落盘——投递状态翻转频繁（每条消息
    pending→ok 至少一次），且重启后可通过重投自愈，不必每次都全量重写 1MB。
    """
    while True:
        now = time.time()
        # 投递状态：距上次落盘 ≥5 秒才写（或内容也脏了，则一并写掉）
        do_write = _persist_dirty or (_delivery_dirty and now - _delivery_since >= 5.0)
        if do_write:
            snap = None
            try:
                with _lock:
                    if _persist_dirty or (_delivery_dirty and time.time() - _delivery_since >= 5.0):
                        snap = _persist_take_locked()
            except Exception:
                snap = None
            if snap is not None:
                try:
                    _persist_write(snap)   # 序列化+写盘在锁外，不堵面板接口
                except Exception:
                    _mark_dirty()          # 写失败保留脏标记，下一轮重试
                    _mark_delivery_dirty()
        time.sleep(1)


fs_pusher = fs.FamilysqlPusher(DATA_DIR, _on_delivery_status)


def _recover_pending_deliveries() -> int:
    """重启后补回崩溃/强杀时仍在内存缓冲里的消息。

    queued 已在 JSONL，由 pusher 自动重投；这里只恢复 pending，且只恢复原目标端，
    不因重启后的分流配置变化而扩大投递范围。下游按 source_id 幂等去重。
    """
    if not fs_pusher.configured():
        return 0
    with _lock:
        pending = []
        for m in _messages:
            d = m.get("delivery") or {}
            if d.get("familysql") != "pending":
                continue
            labels = [label for label, status in (d.get("targets") or {}).items()
                      if status == "pending"]
            pending.append((_key(m), m, labels))
    recovered = 0
    for key, m, labels in pending:
        item = fs.build_inbox_item(m)
        if item is None:
            continue
        targets = ["" if label == "默认" else label for label in labels]
        if targets:
            recovered += len(fs_pusher.enqueue_to_targets(key, item, targets))
        else:
            # 兼容旧版没有 targets 明细的 pending 消息。
            recovered += len(fs_pusher.enqueue(key, item))
    if recovered:
        print(f"[info] 已恢复 {recovered} 条重启前待投递消息", flush=True)
    return recovered


_recover_pending_deliveries()
threading.Thread(target=_persist_loop, daemon=True, name="bridge-persist").start()


_shutdown_hook = None


def set_shutdown_hook(hook) -> None:
    """由 run_all 注入：停止采集循环并让 uvicorn 退出。"""
    global _shutdown_hook
    _shutdown_hook = hook


def flush_for_shutdown() -> None:
    """正常退出先把内存投递缓冲写入 JSONL，再把消息与 queued 状态原子落盘。"""
    fs_pusher.persist_buffer()
    snap = None
    with _lock:
        snap = _persist_take_locked()
    if snap is not None:
        _persist_write(snap)


def shutdown() -> None:
    """完整优雅关闭：先停 worker（置停止位并 join，避免其继续用已关闭的
    Session 投递），再把残留缓冲落盘、最后落盘消息。幂等，可重复调用。"""
    fs_pusher.shutdown()
    flush_for_shutdown()


def config_public() -> dict[str, Any]:
    """配置快照（token 打码）：面板展示与采集器读取白名单共用。

    分流里每个端各有一份 token，一并打码并附 `token_set`——
    前端原样回传空串表示「不修改」，传一个空格表示「清除」。
    """
    cfg = fs.load_config_cached(DATA_DIR)
    out = dict(cfg)
    out["familysql_token"] = ""
    out["token_set"] = bool(cfg["familysql_token"])
    routes = []
    for r in cfg.get("routes") or []:
        if not isinstance(r, dict):
            continue
        r2 = dict(r)
        r2["token_set"] = bool(r2.get("token"))
        r2["token"] = ""
        routes.append(r2)
    out["routes"] = routes
    return out


def _init_delivery(m: dict[str, Any], key: str) -> None:
    """入库即决定投递路径：已配置 → 按会话分流入缓冲（pending）；否则仅记录（off）。

    白名单语义 v2（推送开关）：白名单是**显式推送清单**——只有勾选的会话
    推送 familysql，不勾或名单为空 = 只进面板不推送（宁可不推，不可误推）。
    与采集解耦：采集器不再按白名单过滤，所有会话照常采集进面板。
    勾选/取消对下一条入库消息生效，已入库消息不变。
    """
    if not fs_pusher.configured():
        m["delivery"] = {"familysql": "off", "detail": "familysql 未配置或未启用"}
        return
    wl = {str(x).strip()
          for x in (fs.load_config_cached(DATA_DIR).get("whitelist") or [])
          if str(x).strip()}
    if not wl or (m.get("user") not in wl and m.get("user_name") not in wl):
        # 未勾选（含名单为空）：消息只进面板，不推送。空名单=零推送是刻意的
        # 安全默认——配好 familysql 但忘勾名单时，不会把全部私聊推出去。
        m["delivery"] = {"familysql": "skipped", "detail": "未勾选推送（仅面板）"}
        return
    item = fs.build_inbox_item(m)
    if item is None:
        m["delivery"] = {"familysql": "skipped", "detail": "缺少 user 字段"}
        return
    targets = fs_pusher.enqueue(key, item)
    if not targets:
        # route_default=drop 且未命中任何分流：消息只进面板，不投递
        m["delivery"] = {"familysql": "skipped", "detail": "未匹配任何分流（不投递）"}
        return
    names = [fs.target_label(t) for t in targets]
    m["delivery"] = {"familysql": "pending", "detail": "→ " + "、".join(names),
                     "targets": {n: "pending" for n in names}}


class PushBody(BaseModel):
    messages: list[dict[str, Any]]
    source: str = ""


class ConfigBody(BaseModel):
    """部分更新：只改显式传入的字段；token 传空字符串 = 不修改、传单个空格 = 清除。"""
    whitelist: list[str] | None = None
    poll_interval: int | None = None
    familysql_url: str | None = None
    familysql_token: str | None = None
    familysql_enabled: bool | None = None
    inbox_batch_size: int | None = None
    inbox_flush_interval: int | None = None
    inbox_queue_max: int | None = None
    routes: list[dict[str, Any]] | None = None
    route_default: str | None = None


class TestBody(BaseModel):
    """连接测试目标：name 为空 = 顶层默认端，否则测同名分流。"""
    name: str | None = None


def _check_auth(authorization: str | None) -> None:
    if TOKEN and authorization != f"Bearer {TOKEN}":
        raise HTTPException(status_code=401, detail="unauthorized")


@app.get("/api/health")
def health() -> dict[str, Any]:
    # 健康检查保持公开（无敏感内容），前端据此决定是否要 token
    return {
        "ok": True,
        "messages": len(_messages),
        "max_messages": MAX_MESSAGES,
        "auth_required": bool(TOKEN),
    }


def ingest_messages(messages: list[dict[str, Any]], source: str = "") -> dict[str, Any]:
    """入库入口：HTTP /api/ingest 与一体化模式的进程内直存共用此函数。

    去重（shard:user:sort_seq）→ 打 received_at 时间戳 → 置脏（后台合并落盘）→
    刷新心跳。窗口满时同步淘汰被挤出消息的去重键，保证 _seen 不随运行时长膨胀。
    """
    global _last_ingest_at, _messages_rev, _chats_rev
    added = 0
    with _lock:
        for m in messages:
            k = _key(m)
            if k in _seen:
                continue
            if len(_messages) >= MAX_MESSAGES:
                # deque 会自动丢弃最左（最旧）一条，对应的去重键与映射必须一起淘汰
                _evict_key = _key(_messages[0])
                _seen.discard(_evict_key)
                _by_key.pop(_evict_key, None)
            _seen.add(k)
            _by_key[k] = m
            m.setdefault("received_at", int(time.time()))
            _messages.append(m)
            _init_delivery(m, k)
            added += 1
        if added:
            _messages_rev += 1
            _chats_rev += 1
            _mark_dirty()   # 由 persist 线程合并落盘（每批全量重写 1MB 太浪费）
        if messages:
            _last_ingest_at = int(time.time())
    return {"added": added, "total": len(_messages)}


@app.post("/api/ingest")
def ingest(body: PushBody, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return ingest_messages(body.messages, body.source)


def _etag(kind: str, rev: int, parts: list[Any]) -> str:
    """revision + 查询条件生成弱验证器；进程内递增，浏览器重启不沿用旧值。"""
    raw = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]
    return f'W/"{kind}-{rev}-{digest}"'


def _filter(items: list[dict[str, Any]], chat: str | None,
            q: str | None, mtype: str | None) -> list[dict[str, Any]]:
    """统一过滤：会话（用户名/昵称精确匹配）、内容/发送者关键词、消息类型。

    chat 用精确匹配而非子串：子串会让 wxid_abc 命中 wxid_abcdef，串会话。
    面板点选传的就是完整 chat_id，精确匹配不影响使用；昵称也按全等匹配。
    """
    if chat:
        items = [m for m in items
                 if str(m.get("user", "")) == chat or str(m.get("user_name", "")) == chat]
    if q:
        needle = q.lower()
        items = [m for m in items
                 if needle in str(m.get("content", "")).lower()
                 or needle in str(m.get("sender_name", "")).lower()
                 or needle in str(m.get("sender_username", "")).lower()]
    if mtype:
        items = [m for m in items if str(m.get("type", "")) == mtype]
    return items


@app.get("/api/messages")
def list_messages(response: Response, limit: int = 200, offset: int = 0,
                  chat: str | None = None, q: str | None = None, type: str | None = None,
                  authorization: str | None = Header(default=None),
                  if_none_match: str | None = Header(default=None, alias="If-None-Match")) -> Any:
    _check_auth(authorization)
    limit = max(1, min(limit, 2000))
    offset = max(0, offset)
    with _lock:
        items = list(_messages)
    items = _filter(items, chat, q, type)
    # offset 从「最新一条」往前数：offset=0 是最新窗口，翻页往更旧的方向走
    end = len(items) - offset
    window = items[max(0, end - limit):end]
    # ETag 按视图签名而不是全局 rev：消息入库后内容不可变，客户端可见的只有
    # 本窗口的消息 ID 与投递状态。用全局 rev 的话，任何一个会话进来一条新消息
    # 就让所有会话的 304 全部失效——面板「连续切换会话都要重新下载整窗 JSON」
    # 的卡顿根源。签名计算是 O(窗口条数) 的字符串拼接（≤2000，<1ms），远比
    # 序列化整窗 JSON 便宜。
    win_sig = "|".join(
        f"{m.get('server_id')}:{(m.get('delivery') or {}).get('familysql', '')}"
        for m in window
    )
    etag = _etag("msg", 0, [limit, offset, chat, q, type, len(items), win_sig])
    response.headers["Cache-Control"] = "no-cache"
    response.headers["ETag"] = etag
    if if_none_match == etag:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "no-cache"})
    return {"total": len(items), "messages": list(reversed(window))}


@app.get("/api/stats")
def stats(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    with _lock:
        items = list(_messages)
        chat_counter = Counter()
        types = Counter()
        pending = fs_queued_msgs = fs_failed_msgs = 0
        for m in items:
            chat_counter[str(m.get("user_name") or m.get("user") or "?")] += 1
            types[str(m.get("type") or "?")] += 1
            ds = (m.get("delivery") or {}).get("familysql")
            if ds in ("pending", "queued"):
                pending += 1
            if ds == "queued":
                fs_queued_msgs += 1
            elif ds == "failed":
                fs_failed_msgs += 1
        last = _last_ingest_at
        # 面板「失败」按消息当前状态计数；累计 attempts 失败不会在重投成功后回退。
    cfg = fs.load_config_cached(DATA_DIR)   # 面板倒计时需要知道当前轮询间隔
    return {
        "total": len(items),
        "chats": len(chat_counter),
        "type_counts": dict(types.most_common()),
        "last_ingest_at": last,
        "server_now": int(time.time()),
        "max_messages": MAX_MESSAGES,
        "poll_interval": int(cfg.get("poll_interval") or 30),
        # 采集器真心跳与运行状态（最近一次 /api/sessions 上报）
        "last_seen_at": max(last, _last_status_at),
        "status_report_at": _last_status_at,
        "key_reads": _collector_status.get("key_reads"),
        "last_key_read_at": _collector_status.get("last_key_read_at"),
        "key_cache_at": _collector_status.get("key_cache_at"),
        "key_ok": _collector_status.get("key_ok"),
        "key_total": _collector_status.get("key_total"),
        "collector_started_at": _collector_status.get("started_at"),
        # familysql 投递链路（对齐 master /api/status 的语义）
        "fs_configured": fs_pusher.configured(),
        "buffer_size": fs_pusher.buffer_size(),
        "queue_watermark": fs_pusher.queue_rows(),
        "queue_dropped": fs_pusher.stats["dropped"],
        "fs_delivered": fs_pusher.stats["delivered"],
        "fs_duplicated": fs_pusher.stats["duplicated"],
        "fs_invalid": fs_pusher.stats["invalid"],
        "fs_bad_lines": fs_pusher.stats["bad_lines"],
        # fs_failed 是「累计投递尝试失败次数」，重投成功也不会减少，仅供诊断；
        # 面板上的「失败/待重投」用下面两个按消息状态数出来的值。
        "fs_failed": fs_pusher.stats["failed"],
        "fs_failed_msgs": fs_failed_msgs,
        "fs_queued": fs_queued_msgs,
        "fs_received": fs_pusher.stats["received"],
        "fs_last_error": fs_pusher.last_error[:200],
        # 分端计数（键是端显示名：「默认」/ 用户起的名字）
        "fs_by_target": {fs.target_label(t): dict(v) for t, v in fs_pusher.by_target.items()},
        "pending": pending,
    }


class SessionsBody(BaseModel):
    sessions: list[dict[str, Any]]
    status: dict[str, Any] | None = None


@app.post("/api/sessions")
def sessions_upsert(body: SessionsBody, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """采集器每轮上报：会话元数据（无消息内容）+ 运行状态（真心跳）。"""
    _check_auth(authorization)
    return ingest_sessions(body.sessions, body.status)


@app.get("/api/chats")
def chats(response: Response, authorization: str | None = Header(default=None),
          if_none_match: str | None = Header(default=None, alias="If-None-Match")) -> Any:
    """会话列表（面板白名单编辑用）：已采集会话 + 会话发现到的未采集会话，
    按最近活跃倒序，附白名单状态与采集标记。"""
    _check_auth(authorization)
    etag = _etag("chats", _chats_rev, [])
    response.headers["Cache-Control"] = "no-cache"
    response.headers["ETag"] = etag
    if if_none_match == etag:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "no-cache"})
    cfg = fs.load_config_cached(DATA_DIR)
    wl = set(cfg["whitelist"])
    with _lock:
        agg: dict[str, dict[str, Any]] = {}
        for m in _messages:
            u = str(m.get("user", "") or "")
            if not u:
                continue
            c = agg.setdefault(u, {"chat_id": u, "name": str(m.get("user_name") or u),
                                   "count": 0, "last_time": 0})
            c["count"] += 1
            ct = m.get("create_time") or 0
            if ct > c["last_time"]:
                c["last_time"] = ct
        discovered = {u: dict(v) for u, v in _sessions.items()}
    # 合并发现到的未采集会话（count=0）；已采集会话缺真实昵称时用发现昵称补
    for u, d in discovered.items():
        if u not in agg:
            agg[u] = {"chat_id": u, "name": str(d.get("name") or u),
                      "count": 0, "last_time": int(d.get("last_time") or 0)}
        elif agg[u]["name"] == u and d.get("name") and d["name"] != u:
            agg[u]["name"] = d["name"]
    for u in cfg["whitelist"]:
        if u not in agg:
            agg[u] = {"chat_id": u, "name": u, "count": 0, "last_time": 0}
    items = sorted(agg.values(), key=lambda x: x["last_time"], reverse=True)
    for c in items:
        # 推送白名单是显式清单：只有勾选的会话算「推送中」（空名单 = 零推送）
        c["whitelisted"] = c["chat_id"] in wl
        c["collected"] = c["count"] > 0
        # 该会话当前会投往哪些端（面板直接显示「→ 家庭、工作」，不用再算一遍）
        c["route"] = [fs.target_label(t) for t in fs.route_targets(
            cfg, {"chat_key": c["chat_id"],
                  "chat_name": "" if c["name"] == c["chat_id"] else c["name"]})]
    # filter_all 已废弃（旧「空名单=收全部」语义的兼容字段），恒为 False
    return {"chats": items, "whitelist": cfg["whitelist"], "filter_all": False,
            "route_default": cfg.get("route_default") or "default"}


@app.get("/api/config")
def get_config(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return config_public()


@app.post("/api/config")
def set_config(body: ConfigBody, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    global _chats_rev
    _check_auth(authorization)
    current = fs.load_config(DATA_DIR)
    patch = {k: v for k, v in body.model_dump().items() if v is not None}
    if patch.get("familysql_token") == "":
        # GET /api/config 返回打码空串，前端原样回传 "" 表示「不修改」。
        # 真要清除 token：传单个空格（save_config 会 strip 成空字符串）。
        patch["familysql_token"] = current["familysql_token"]
    if "routes" in patch:
        # 分流整表替换；单条 token 留空 = 沿用同名旧路由的 token（与顶层同一规则），
        # 传一个空格 = 清除该端 token。改名会被当成新路由 → 需要重填 token。
        old = {str(r.get("name")): r for r in current.get("routes") or [] if isinstance(r, dict)}
        fixed = []
        for r in patch["routes"] or []:
            if not isinstance(r, dict):
                fixed.append(r)
                continue
            r = dict(r)
            tok = str(r.get("token") or "")
            if not tok.strip() and str(r.get("name") or "") in old:
                r["token"] = old[str(r.get("name"))].get("token") or ""
            fixed.append(r)
        patch["routes"] = fixed
    try:
        fs.save_config(DATA_DIR, {**current, **patch})
    except fs.ConfigError as e:
        raise HTTPException(status_code=400, detail=str(e))
    fs.invalidate_config_cache(DATA_DIR)   # 读缓存显式失效（save_config 的 os.replace 已改 mtime，双保险）
    fs_pusher.invalidate_cfg()   # 保存即生效，不等 1s 缓存过期
    _chats_rev += 1              # 白名单/分流展示已变化，下一次 /api/chats 不能回 304
    return {"ok": True, "config": config_public()}


@app.post("/api/test-familysql")
def test_familysql(body: TestBody | None = None,
                   authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return fs_pusher.test_connection((body.name if body else None) or None)


@app.post("/api/flush-now")
def flush_now(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    result = fs_pusher.flush_now_sync()
    snap = None
    with _lock:
        snap = _persist_take_locked()
    if snap is not None:
        _persist_write(snap)
    return result


@app.delete("/api/messages")
def clear(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    global _messages, _seen, _by_key, _last_ingest_at, _messages_rev, _chats_rev
    _check_auth(authorization)
    with _lock:
        _messages = deque(maxlen=MAX_MESSAGES)
        _seen = set()
        _by_key = {}
        _last_ingest_at = 0
        _messages_rev += 1
        _chats_rev += 1
        snap = _persist_take_locked()
    if snap is not None:
        _persist_write(snap)
    return {"ok": True}


@app.post("/api/shutdown")
def request_shutdown(request: Request,
                     authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """仅供本机停止脚本使用：先落盘，再通知 run_all 优雅退出。"""
    client = request.client.host if request.client else ""
    if not _is_loopback(client):
        raise HTTPException(status_code=403, detail="shutdown is loopback-only")
    _check_auth(authorization)
    if _shutdown_hook is None:
        raise HTTPException(status_code=503, detail="shutdown hook is not installed")
    # 先把消息与投递状态落盘（不在这里停 pusher / close session——那由
    # run_all 的 finally → bridge_app.shutdown() 统一做，保证顺序正确）。
    snap = None
    with _lock:
        snap = _persist_take_locked()
    if snap is not None:
        _persist_write(snap)
    _shutdown_hook()
    return {"ok": True}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(Path(__file__).parent / "static" / "index.html")


app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")
