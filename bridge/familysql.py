"""familysql 资料池投递（与 master 插件同构的"纯桥"投递层）。

契约对齐 master：src/wechat_ai_dingtalk/plugin.py
- 批量投递：POST {familysql_url}/api/inbox，JSON 数组，Bearer token，15s 超时
- 连通测试：GET  {familysql_url}/api/metadata（200=ok，401=token 不对）
- 失败落盘：jsonl 一行一条追加，容量上限（默认 5000）超出丢最旧
- source_id 幂等去重：local-{shard}-{local_id} 优先，缺省按内容合成 hash
- kind 分类：text/voice/system/image/video/emoji/other；语音只留时长占位

配置持久化：{BRIDGE_DATA_DIR}/config.json（原子写）。面板 /api/config 保存即
热重载；初始默认值来自环境变量（COLLECT_CHATS / FAMILYSQL_URL / FAMILYSQL_TOKEN）。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

try:
    import requests
except ImportError:  # pragma: no cover - 面板演示/无网络环境仍可加载
    requests = None

QUEUE_FILENAME = "familysql_queue.jsonl"
CONFIG_FILENAME = "config.json"

# 消息类型名（db.MSG_TYPE_NAMES 中文）→ familysql kind
_KIND_BY_TYPE = {
    "文本": "text", "语音": "voice", "系统": "system", "拍一拍": "system",
    "图片": "image", "视频": "video", "表情": "emoji", "动画表情": "emoji",
    "文件": "file", "引用": "other", "链接": "other", "小程序": "other",
    "位置": "other", "名片": "other", "转账": "other", "红包": "other",
}
_VOICE_LEN_RE = re.compile(r'voicelength="(\d+)"')

DEFAULTS = {
    "version": 1,
    "whitelist": [],            # 空列表 = 不过滤（全部会话）
    "poll_interval": 30,        # 采集器轮询间隔秒（面板可调，1-600；热重载）
    "familysql_url": "",
    "familysql_token": "",
    "familysql_enabled": True,
    "inbox_batch_size": 20,
    "inbox_flush_interval": 30,  # 不足一批时最多延迟 N 秒入池
    "inbox_queue_max": 5000,
}


def config_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def queue_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / QUEUE_FILENAME


class ConfigError(ValueError):
    """配置校验失败（/api/config 返回 400）。"""


def load_config(data_dir: str | Path) -> dict[str, Any]:
    """读配置文件；不存在时用环境变量生成默认值并落盘。"""
    cfg = dict(DEFAULTS)
    env_chats = [s.strip() for s in os.getenv("COLLECT_CHATS", "").split(",") if s.strip()]
    if env_chats:
        cfg["whitelist"] = env_chats
    try:
        cfg["poll_interval"] = int(os.getenv("POLL_INTERVAL", "30"))
    except ValueError:
        cfg["poll_interval"] = 30
    if os.getenv("FAMILYSQL_URL", "").strip():
        cfg["familysql_url"] = os.getenv("FAMILYSQL_URL", "").strip()
    if os.getenv("FAMILYSQL_TOKEN", "").strip():
        cfg["familysql_token"] = os.getenv("FAMILYSQL_TOKEN", "").strip()
    p = config_path(data_dir)
    if p.exists():
        try:
            stored = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(stored, dict):
                cfg.update({k: v for k, v in stored.items() if k in DEFAULTS})
        except (OSError, ValueError):
            pass  # 配置损坏 → 回退默认值，不阻断启动
    else:
        save_config(data_dir, cfg)
    return cfg


def save_config(data_dir: str | Path, cfg: dict[str, Any]) -> dict[str, Any]:
    """校验 + 原子写回（tmp + os.replace）。返回规整后的配置。"""
    merged = {**DEFAULTS, **{k: cfg.get(k, DEFAULTS[k]) for k in DEFAULTS}}
    url = str(merged["familysql_url"]).strip()
    if url and not (url.startswith("http://") or url.startswith("https://")):
        raise ConfigError("familysql_url 必须以 http:// 或 https:// 开头")
    merged["familysql_url"] = url.rstrip("/")
    merged["familysql_token"] = str(merged["familysql_token"]).strip()
    merged["familysql_enabled"] = bool(merged["familysql_enabled"])
    try:
        batch = int(merged["inbox_batch_size"])
        flush_iv = int(merged["inbox_flush_interval"])
        qmax = int(merged["inbox_queue_max"])
    except (TypeError, ValueError):
        raise ConfigError("批量/延迟/队列上限必须是整数")
    if not 1 <= batch <= 200:
        raise ConfigError("inbox_batch_size 取值 1-200")
    if not 0 <= flush_iv <= 3600:
        raise ConfigError("inbox_flush_interval 取值 0-3600 秒")
    if qmax < 100:
        raise ConfigError("inbox_queue_max 至少 100")
    merged["inbox_batch_size"], merged["inbox_flush_interval"] = batch, flush_iv
    merged["inbox_queue_max"] = qmax
    try:
        pi = int(merged["poll_interval"])
    except (TypeError, ValueError):
        raise ConfigError("轮询间隔必须是整数")
    # 下限 5 秒：每轮若微信库有变动会整库重建快照（约 30MB 解密），
    # 间隔过小会与微信自身写盘抢磁盘、也让采集进程长时间占 CPU。
    if not 5 <= pi <= 600:
        raise ConfigError("轮询间隔取值 5-600 秒（低于 5 秒会频繁重建整库快照）")
    merged["poll_interval"] = pi
    wl = merged["whitelist"]
    if not isinstance(wl, list) or any(not isinstance(x, str) or len(x) > 64 for x in wl):
        raise ConfigError("whitelist 必须是 username 字符串数组")
    merged["whitelist"] = [x for x in wl if x.strip()]
    p = config_path(data_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)
    return merged


def build_inbox_item(m: dict[str, Any]) -> dict[str, Any] | None:
    """消息字典 → familysql inbox 记录（对齐 master _build_inbox_item）。"""
    chat_key = str(m.get("user", "")).strip()
    if not chat_key:
        return None
    tname = str(m.get("type", "")) or "other"
    kind = _KIND_BY_TYPE.get(tname, "other")
    content = str(m.get("content", "") or "")
    if kind == "text":
        content = content.strip()
    elif kind == "voice":
        # 语音不解析语义，只留时长占位（familysql 侧以后接转写）
        match = _VOICE_LEN_RE.search(content)
        if match:
            sec = max(1, round(int(match.group(1)) / 1000))
            content = f"[语音 ~{sec}s]"
        elif not content.startswith("[语音"):
            content = "[语音]"
    elif kind == "system":
        content = content if content.startswith("[系统]") else "[系统] " + content[:200].strip()
    elif kind in ("image", "video", "emoji"):
        content = content if content.startswith("[") else f"[{tname}]"
    else:
        content = (f"[{tname}] " + content[:100].strip()).strip()
    is_self = 1 if m.get("is_self") else 0
    sender = str(m.get("sender_name") or ("我" if is_self else ""))
    ts = ""
    ct = m.get("create_time")
    if ct:
        try:
            ts = datetime.fromtimestamp(float(ct)).astimezone().isoformat(timespec="seconds")
        except (TypeError, ValueError, OSError, OverflowError):
            ts = ""
    # source_id：本地库主键带 shard 前缀保证跨分片唯一；都没有则按内容合成
    # （familysql 按 source_id 幂等去重，重复投递会被静默丢弃）
    local_id = m.get("local_id")
    shard = str(m.get("shard", "") or "0")
    if local_id:
        source_id = f"local-{shard}-{local_id}"
    else:
        digest = hashlib.sha1(
            f"{chat_key}|{ts}|{sender}|{content}".encode("utf-8", "ignore")).hexdigest()[:16]
        source_id = f"hash-{digest}"
    return {
        "source": "wechat-win",
        "source_id": source_id,
        "chat_key": chat_key,
        "chat_name": str(m.get("user_name", "") or ""),
        "sender": sender,
        "is_self": is_self,
        "kind": kind,
        "content": content,
        "msg_ts": ts,
    }


class FamilysqlPusher:
    """缓冲 → 批量 POST → 失败落盘 jsonl → 自动重试。

    线程模型：后台 worker 每秒检查「达到批量大小 / 超过最长等待 / flush 事件」；
    /api/flush-now 直接在请求线程同步 drain（对齐 master flush_now_sync）。
    on_status(key, status, detail) 由桥回调更新消息投递状态并持久化。
    """

    def __init__(self, data_dir: str | Path, on_status: Callable[[str, str, str], None]):
        self.data_dir = Path(data_dir)
        self._on_status = on_status
        self._buf: list[tuple[str, dict]] = []       # (msg_key, inbox_item)
        self._buf_since: float | None = None
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = False
        self.stats = {"delivered": 0, "failed": 0, "dropped": 0, "received": 0}
        self.last_error = ""
        # queue_rows 缓存：(mtime_ns, size) → 行数。面板每 5 秒查一次，
        # 队列文件通常不存在或没变化，没必要每次把整个 jsonl 读进内存数一遍。
        self._qr_lock = threading.Lock()
        self._qr_sig: tuple[int, int] | None = None
        self._qr_n = 0
        # 配置缓存（TTL 1 秒）：入库时每条消息都要判断「是否已配置/批量多大」，
        # 原来每条都读一次 config.json（约 0.2ms × N）。面板保存后 ≤1 秒生效。
        self._cfg_cache: tuple[float, dict[str, Any]] | None = None
        self._thread = threading.Thread(target=self._worker, daemon=True, name="familysql-push")
        self._thread.start()

    # ---- 状态与入队 ----

    def _cfg(self, ttl: float = 1.0) -> dict[str, Any]:
        """带 TTL 的配置读取：热重载延迟 ≤ttl 秒，换来批量入库不再每行读一次文件。"""
        now = time.time()
        c = self._cfg_cache
        if c is not None and now - c[0] < ttl:
            return c[1]
        cfg = load_config(self.data_dir)
        self._cfg_cache = (now, cfg)
        return cfg

    def configured(self) -> bool:
        cfg = self._cfg()
        return bool(cfg["familysql_enabled"] and cfg["familysql_url"])

    def enqueue(self, key: str, item: dict[str, Any]) -> None:
        self.stats["received"] += 1
        with self._lock:
            self._buf.append((key, item))
            if self._buf_since is None:
                self._buf_since = time.time()
            n = len(self._buf)
        cfg = self._cfg()
        if n >= int(cfg["inbox_batch_size"]):
            self._wake.set()

    def buffer_size(self) -> int:
        with self._lock:
            return len(self._buf)

    def queue_rows(self) -> int:
        """磁盘队列待重投条数。按 (mtime, size) 缓存：未变化不重读文件。

        正常运行时队列文件为空或不存在 → 命中缓存/直接返回 0；
        失败落盘或重投后文件被原子替换，mtime 变化 → 下次自动重数。
        """
        p = queue_path(self.data_dir)
        try:
            st = p.stat()
        except OSError:
            with self._qr_lock:
                self._qr_sig, self._qr_n = None, 0
            return 0
        sig = (st.st_mtime_ns, st.st_size)
        with self._qr_lock:
            if sig == self._qr_sig:
                return self._qr_n
        n = 0
        try:
            # 流式逐行计数：不把整个文件读成一个字符串再 splitlines（大队列省内存）
            with p.open("r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    if line.strip():
                        n += 1
        except OSError:
            return 0
        with self._qr_lock:
            self._qr_sig, self._qr_n = sig, n
        return n

    # ---- 投递 ----

    def _headers(self) -> dict[str, str]:
        cfg = self._cfg()
        token = str(cfg["familysql_token"] or "")
        return {"Authorization": f"Bearer {token}"} if token else {}

    def _post_batch(self, items: list[dict]) -> dict:
        cfg = self._cfg()
        url = str(cfg["familysql_url"]).strip().rstrip("/")
        resp = requests.post(f"{url}/api/inbox", json=items,
                             headers=self._headers(), timeout=15)
        resp.raise_for_status()
        return resp.json() or {}

    def _save_to_queue(self, buf: list[tuple[str, dict]]) -> None:
        """投递失败：追加磁盘队列（jsonl 一行一条），容量上限丢最旧。"""
        cfg = self._cfg()
        cap = int(cfg["inbox_queue_max"])
        p = queue_path(self.data_dir)
        p.parent.mkdir(parents=True, exist_ok=True)
        lines: list[str] = []
        if p.exists():
            try:
                lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
            except OSError:
                lines = []
        for key, item in buf:
            lines.append(json.dumps({"key": key, "item": item}, ensure_ascii=False))
        overflow = max(0, len(lines) - cap)
        if overflow:
            lines = lines[overflow:]
            self.stats["dropped"] += overflow
        tmp = p.with_suffix(".tmp")
        tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        os.replace(tmp, p)

    def _drain_locked_buffer(self) -> dict:
        """取一整批缓冲投递；成功 ok，失败落盘 queued。返回摘要。"""
        cfg = self._cfg()
        batch_size = max(1, int(cfg["inbox_batch_size"]))
        flushed = queued = 0
        error = ""
        while True:
            with self._lock:
                batch = self._buf[:batch_size]
            if not batch:
                break
            try:
                self._post_batch([item for _, item in batch])
            except Exception as e:
                error = str(e)[:200]
                self.last_error = error
                self._save_to_queue(batch)
                with self._lock:
                    del self._buf[:len(batch)]
                for key, _ in batch:
                    self._on_status(key, "queued", f"投递失败落盘: {error}")
                self.stats["failed"] += len(batch)
                queued += len(batch)
                break  # 连续失败立即停止，等下次重试（避免雪崩）
            with self._lock:
                del self._buf[:len(batch)]
            for key, _ in batch:
                self._on_status(key, "ok", "已投递 familysql")
            self.stats["delivered"] += len(batch)
            flushed += len(batch)
        with self._lock:
            if not self._buf:
                self._buf_since = None
        return {"flushed": flushed, "queued": queued, "error": error}

    def _retry_disk_queue(self) -> dict:
        """磁盘队列重投：成功一批就重写文件摘掉对应行并回写消息状态，失败保留。"""
        p = queue_path(self.data_dir)
        if not p.exists():
            return {"retried": 0, "error": ""}
        try:
            lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
        except OSError:
            return {"retried": 0, "error": ""}
        if not lines:
            return {"retried": 0, "error": ""}
        cfg = self._cfg()
        batch_size = max(1, int(cfg["inbox_batch_size"])) * 4
        entries = []  # (key, item)
        for ln in lines:
            try:
                obj = json.loads(ln)
                entries.append((str(obj.get("key") or ""), obj.get("item") or {}))
            except ValueError:
                continue
        ok_n = 0
        error = ""
        for i in range(0, len(entries), batch_size):
            batch = [(k, it) for k, it in entries[i:i + batch_size] if it]
            if not batch:
                continue
            try:
                self._post_batch([it for _, it in batch])
                ok_n += len(batch)
                for key, _ in batch:
                    self._on_status(key, "ok", "落盘队列重投成功")
            except Exception as e:
                error = str(e)[:200]
                for key, _ in batch:
                    self._on_status(key, "queued", f"重投失败: {error}")
                break
        if ok_n:
            keep = lines[ok_n:]
            tmp = p.with_suffix(".tmp")
            tmp.write_text("\n".join(keep) + ("\n" if keep else ""), encoding="utf-8")
            os.replace(tmp, p)
            self.stats["delivered"] += ok_n
        if error:
            self.last_error = error
        return {"retried": ok_n, "error": error}

    def drain(self) -> dict:
        """立即投递：先重试磁盘队列，再冲缓冲。/api/flush-now 与 worker 共用。"""
        if not self.configured():
            with self._lock:
                n = len(self._buf)
            return {"flushed": 0, "retried": 0, "queued": n, "error": "familysql 未配置，仅记录不投递"}
        if requests is None:
            return {"flushed": 0, "retried": 0, "queued": 0, "error": "requests 未安装，无法投递"}
        retry = self._retry_disk_queue()
        result = self._drain_locked_buffer()
        result["retried"] = retry["retried"]
        if retry["error"]:
            result["error"] = result["error"] or retry["error"]
        return result

    def flush_now_sync(self) -> dict:
        return self.drain()

    def test_connection(self) -> dict[str, Any]:
        """管理台连接测试：GET /api/metadata（对齐 master test_familysql）。"""
        cfg = self._cfg()
        url = str(cfg["familysql_url"] or "").strip().rstrip("/")
        if not url:
            return {"ok": False, "detail": "未配置 URL"}
        if requests is None:
            return {"ok": False, "detail": "requests 未安装"}
        try:
            resp = requests.get(f"{url}/api/metadata", headers=self._headers(), timeout=10)
            if resp.status_code == 200:
                data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
                people = data.get("people") if isinstance(data, dict) else None
                n = len(people) if isinstance(people, list) else "?"
                return {"ok": True, "detail": f"ok（连接成功，人物数 {n}）"}
            detail = f"HTTP {resp.status_code}" + ("（401 = token 不对）" if resp.status_code == 401 else "")
            return {"ok": False, "detail": detail}
        except Exception as e:
            return {"ok": False, "detail": f"连接失败: {e}"}

    # ---- 后台 worker ----

    def _worker(self) -> None:
        while not self._stop:
            cfg = self._cfg()
            flush_iv = max(5, int(cfg["inbox_flush_interval"]) or 30)
            with self._lock:
                due = (self._buf_since is not None
                       and time.time() - self._buf_since >= flush_iv)
            if due or self._wake.is_set():
                self._wake.clear()
                if self.configured():
                    try:
                        self.drain()
                    except Exception as e:  # worker 永不退出
                        self.last_error = str(e)[:200]
            self._wake.wait(timeout=2)

    def shutdown(self) -> None:
        self._stop = True
        self._wake.set()
