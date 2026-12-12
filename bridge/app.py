"""桥接服务：接收宿主机采集器推送的微信消息，提供 HTTP API 与前端展示。

部署约束：本服务运行在 Docker 容器内，不接触微信进程内存；
只读采集在宿主机完成（collector/host_collector.py），通过 HTTP 推送到本服务。

鉴权：设置 BRIDGE_TOKEN 后，除 /api/health 与静态页面外的全部接口（含 GET）
都要求 `Authorization: Bearer <token>`——消息内容属于隐私，读接口不能裸奔。
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DATA_DIR = Path(os.getenv("BRIDGE_DATA_DIR", "/app/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
STORE_PATH = DATA_DIR / "messages.json"
TOKEN = os.getenv("BRIDGE_TOKEN", "").strip() or None
MAX_MESSAGES = int(os.getenv("BRIDGE_MAX_MESSAGES", "2000"))

app = FastAPI(title="WeChat read-only bridge")

if not TOKEN:
    print("[warn] 未设置 BRIDGE_TOKEN：全部接口无鉴权（含消息读取）。"
          "请务必通过 docker-compose 的 127.0.0.1 端口映射仅在本机回环访问。",
          flush=True)

_lock = threading.Lock()
_messages: deque[dict[str, Any]] = deque(maxlen=MAX_MESSAGES)
_seen: set[str] = set()
_last_ingest_at: int = 0  # 采集器最近一次成功推送的时间（心跳）


def _key(m: dict[str, Any]) -> str:
    return f"{m.get('shard', '')}:{m.get('user', '')}:{m.get('sort_seq', m.get('local_id'))}"


def _load() -> None:
    global _messages, _seen, _last_ingest_at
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


def _persist() -> None:
    # 原子写：先写临时文件再替换，避免进程中断留下半截 JSON（_load 会静默丢弃损坏文件）
    tmp = STORE_PATH.with_suffix(".json.tmp")
    tmp.write_text(
        json.dumps(list(_messages), ensure_ascii=False, indent=2), encoding="utf-8"
    )
    os.replace(tmp, STORE_PATH)


_load()

# ---------------------------------------------------------------------------
# familysql 资料池投递（与 master 插件同构）：配置热重载 + 缓冲批量 + 落盘重试
# ---------------------------------------------------------------------------
import familysql as fs  # noqa: E402

_delivery_dirty = False


def _on_delivery_status(key: str, status: str, detail: str) -> None:
    """pusher 线程回调：按 key 更新消息投递状态（内存即时生效，落盘由节流线程负责）。"""
    global _delivery_dirty
    with _lock:
        for m in reversed(_messages):
            if _key(m) == key:
                m["delivery"] = {"familysql": status, "detail": detail[:200]}
                break
    _delivery_dirty = True


def _persist_delivery_loop() -> None:
    global _delivery_dirty
    while True:
        if _delivery_dirty:
            _delivery_dirty = False
            try:
                with _lock:
                    _persist()
            except Exception:
                _delivery_dirty = True
        time.sleep(3)


fs_pusher = fs.FamilysqlPusher(DATA_DIR, _on_delivery_status)
threading.Thread(target=_persist_delivery_loop, daemon=True, name="delivery-persist").start()


def config_public() -> dict[str, Any]:
    """配置快照（token 打码）：面板展示与采集器读取白名单共用。"""
    cfg = fs.load_config(DATA_DIR)
    out = dict(cfg)
    out["familysql_token"] = ""
    out["token_set"] = bool(cfg["familysql_token"])
    return out


def _init_delivery(m: dict[str, Any], key: str) -> None:
    """入库即决定投递路径：已配置 → 入缓冲（pending）；否则仅记录（off）。"""
    if fs_pusher.configured():
        item = fs.build_inbox_item(m)
        if item is None:
            m["delivery"] = {"familysql": "skipped", "detail": "缺少 user 字段"}
            return
        m["delivery"] = {"familysql": "pending", "detail": ""}
        fs_pusher.enqueue(key, item)
    else:
        m["delivery"] = {"familysql": "off", "detail": "familysql 未配置或未启用"}


class PushBody(BaseModel):
    messages: list[dict[str, Any]]
    source: str = ""


class ConfigBody(BaseModel):
    """部分更新：只改显式传入的字段；token 传空字符串 = 清除。"""
    whitelist: list[str] | None = None
    familysql_url: str | None = None
    familysql_token: str | None = None
    familysql_enabled: bool | None = None
    inbox_batch_size: int | None = None
    inbox_flush_interval: int | None = None
    inbox_queue_max: int | None = None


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

    去重（shard:user:sort_seq）→ 打 received_at 时间戳 → 原子持久化 → 刷新心跳。
    """
    global _last_ingest_at
    added = 0
    with _lock:
        for m in messages:
            k = _key(m)
            if k in _seen:
                continue
            _seen.add(k)
            m.setdefault("received_at", int(time.time()))
            _messages.append(m)
            _init_delivery(m, k)
            added += 1
        if added:
            _persist()
        if messages:
            _last_ingest_at = int(time.time())
    return {"added": added, "total": len(_messages)}


@app.post("/api/ingest")
def ingest(body: PushBody, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return ingest_messages(body.messages, body.source)


def _filter(items: list[dict[str, Any]], chat: str | None,
            q: str | None, mtype: str | None) -> list[dict[str, Any]]:
    """统一过滤：会话（username 或昵称）、内容/发送者关键词、消息类型。"""
    if chat:
        items = [m for m in items
                 if chat in str(m.get("user", "")) or chat in str(m.get("user_name", ""))]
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
def list_messages(limit: int = 200, offset: int = 0, chat: str | None = None,
                  q: str | None = None, type: str | None = None,
                  authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    limit = max(1, min(limit, 2000))
    offset = max(0, offset)
    with _lock:
        items = list(_messages)
    items = _filter(items, chat, q, type)
    # offset 从「最新一条」往前数：offset=0 是最新窗口，翻页往更旧的方向走
    end = len(items) - offset
    window = items[max(0, end - limit):end]
    return {"total": len(items), "messages": list(reversed(window))}


@app.get("/api/stats")
def stats(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    with _lock:
        items = list(_messages)
        chats = Counter(str(m.get("user_name") or m.get("user") or "?") for m in items)
        types = Counter(str(m.get("type") or "?") for m in items)
        last = _last_ingest_at
        pending = sum(1 for m in items
                      if (m.get("delivery") or {}).get("familysql") in ("pending", "queued"))
    return {
        "total": len(items),
        "chats": len(chats),
        "chat_counts": dict(chats.most_common()),
        "type_counts": dict(types.most_common()),
        "last_ingest_at": last,
        "server_now": int(time.time()),
        "max_messages": MAX_MESSAGES,
        # familysql 投递链路（对齐 master /api/status 的语义）
        "fs_configured": fs_pusher.configured(),
        "buffer_size": fs_pusher.buffer_size(),
        "queue_watermark": fs_pusher.queue_rows(),
        "queue_dropped": fs_pusher.stats["dropped"],
        "fs_delivered": fs_pusher.stats["delivered"],
        "fs_failed": fs_pusher.stats["failed"],
        "fs_received": fs_pusher.stats["received"],
        "fs_last_error": fs_pusher.last_error[:200],
        "pending": pending,
    }


@app.get("/api/chats")
def chats(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """会话列表（面板白名单编辑用）：按最近消息倒序，附白名单状态。"""
    _check_auth(authorization)
    cfg = fs.load_config(DATA_DIR)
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
    for u in cfg["whitelist"]:
        if u not in agg:
            agg[u] = {"chat_id": u, "name": u, "count": 0, "last_time": 0}
    items = sorted(agg.values(), key=lambda x: x["last_time"], reverse=True)
    for c in items:
        c["whitelisted"] = (not wl) or (c["chat_id"] in wl)
    return {"chats": items, "whitelist": cfg["whitelist"], "filter_all": not wl}


@app.get("/api/config")
def get_config(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return config_public()


@app.post("/api/config")
def set_config(body: ConfigBody, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    current = fs.load_config(DATA_DIR)
    patch = {k: v for k, v in body.model_dump().items() if v is not None}
    if patch.get("familysql_token") == "":
        # GET /api/config 返回打码空串，前端原样回传 "" 表示「不修改」。
        # 真要清除 token：传单个空格（save_config 会 strip 成空字符串）。
        patch["familysql_token"] = current["familysql_token"]
    try:
        merged = fs.save_config(DATA_DIR, {**current, **patch})
    except fs.ConfigError as e:
        raise HTTPException(status_code=400, detail=str(e))
    out = dict(merged)
    out["familysql_token"] = ""
    out["token_set"] = bool(merged["familysql_token"])
    return {"ok": True, "config": out}


@app.post("/api/test-familysql")
def test_familysql(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    return fs_pusher.test_connection()


@app.post("/api/flush-now")
def flush_now(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _check_auth(authorization)
    result = fs_pusher.flush_now_sync()
    with _lock:
        _persist()
    return result


@app.delete("/api/messages")
def clear(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    global _messages, _seen, _last_ingest_at
    _check_auth(authorization)
    with _lock:
        _messages = deque(maxlen=MAX_MESSAGES)
        _seen = set()
        _last_ingest_at = 0
        _persist()
    return {"ok": True}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(Path(__file__).parent / "static" / "index.html")


app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")
