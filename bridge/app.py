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


class PushBody(BaseModel):
    messages: list[dict[str, Any]]
    source: str = ""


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
    return {
        "total": len(items),
        "chats": len(chats),
        "chat_counts": dict(chats.most_common()),
        "type_counts": dict(types.most_common()),
        "last_ingest_at": last,
        "server_now": int(time.time()),
        "max_messages": MAX_MESSAGES,
    }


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
