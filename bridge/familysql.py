"""familysql 资料池投递（与 master 插件同构的"纯桥"投递层）。

契约对齐 master：src/wechat_ai_dingtalk/plugin.py
- 批量投递：POST {familysql_url}/api/inbox，JSON 数组，Bearer token，15s 超时
- 响应解析：received / duplicated / invalid / invalid_ids —— invalid 条目**不重试**
  （master 也是这么处理的，重试无意义），否则会「面板显示已投递、实际没入库」
- 连通测试：GET  {familysql_url}/api/metadata（200=ok，401=token 不对）
- 失败落盘：jsonl 一行一条（带 v/key/item），容量上限（默认 5000）超出丢最旧
- source：按**账号**区分（`wechat-<号指纹>`，无指纹时退回 `wechat`），
  不用程序名——同一 familysql 可能同时接 master 与 win，source 是唯一能表达账号的字段
- source_id：`{号指纹}-srv-{server_id}` 优先（服务端 ID 跨账号/跨重装稳定），
  退化 `{号指纹}-local-{shard}-{local_id}`，再退化 `{号指纹}-hash-{内容摘要}`
- kind 分类：text/voice/system/image/video/emoji/other；语音只留时长占位
  映射表与 master 保持一致（新增类型两边同步改，否则同一条消息在两端归不同类）

配置持久化：{BRIDGE_DATA_DIR}/config.json（原子写）。面板 /api/config 保存即
热重载；初始默认值来自环境变量（COLLECT_CHATS / FAMILYSQL_URL / FAMILYSQL_TOKEN）。
"""
from __future__ import annotations

import hashlib
import html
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
# 无新消息时也定期扫一次落盘队列（秒）。familysql 恢复后靠它自动补投，
# 不用等下一条消息来触发。
QUEUE_SCAN_INTERVAL = 20
CONFIG_FILENAME = "config.json"

# 消息类型名（db.MSG_TYPE_NAMES 中文）→ familysql kind
# 与 master plugin.py 的 _KIND_BY_TYPE 保持同一口径：引用/合并转发算 text（参与归纳），
# 文件暂归 other（master 也没有 file 这个枚举，新增会让 familysql 判 invalid）。
# 两边要改就一起改，否则同一条消息在两个来源里会归到不同类。
_KIND_BY_TYPE = {
    "文本": "text",
    "引用": "text", "引用消息": "text", "合并转发的聊天记录": "text",
    "语音": "voice",
    "图片": "image",
    "视频": "video", "视频号": "video",
    "表情": "emoji", "表情包": "emoji", "动画表情": "emoji",
    "系统": "system", "系统消息": "system", "拍一拍": "system",
    "文件": "other", "链接": "other", "小程序": "other",
    "位置": "other", "名片": "other", "转账": "other", "红包": "other",
}
_VOICE_LEN_RE = re.compile(r'voicelength="(\d+)"')
# 群消息正文前缀：微信把「发言人 wxid:」拼在 content 开头
_ROOM_PREFIX_RE = re.compile(r"^(wxid_[0-9A-Za-z_\-]{4,}|[0-9A-Za-z_\-]{5,32}):\s*\n")
_APPMSG_RE = re.compile(r"<(appmsg|msg|refermsg)\b", re.I)


def _xml_tag(text: str, tag: str) -> str:
    """从微信 XML 里取一个字段，兼容 <![CDATA[…]]> 与实体转义。

    不用 XML 解析器：微信的 appmsg 常有未闭合/非标准片段，解析器会整体失败，
    而这里只需要「取不到就退回原文」，逐字段正则更稳。
    """
    m = re.search(rf"<{tag}>(.*?)</{tag}>", text, re.S | re.I)
    if not m:
        return ""
    val = m.group(1)
    cd = re.match(r"\s*<!\[CDATA\[(.*?)\]\]>\s*$", val, re.S)
    if cd:
        val = cd.group(1)
    else:
        val = re.sub(r"<!\[CDATA\[|\]\]>", "", val)
    return html.unescape(val).strip()


def _appmsg_text(raw: str, tname: str) -> str:
    """引用 / 合并转发 / 链接 / 文件 / 小程序 的 XML → 可读正文。

    只投 XML 有两个坏处：正文（引用回复的实际内容）根本不在前 100 字符里，
    整段 XML 进 text 字段又会让下游把它当文本分析。这里按微信结构取
    <title> 与 <refermsg>（displayname + content）。
    """
    title = _xml_tag(raw, "title")
    refer = _xml_tag(raw, "refermsg")
    if refer:
        who = _xml_tag(refer, "displayname")
        quoted = _xml_tag(refer, "content")
        if quoted and _APPMSG_RE.search(quoted):
            quoted = _xml_tag(quoted, "title") or ""
        quoted = quoted[:60]
        tail = f"（引用 {who or '对方'}：{quoted}）" if quoted else (f"（引用 {who}）" if who else "")
        body = title or quoted
        return (body + tail).strip() or f"[{tname}]"
    desc = _xml_tag(raw, "des")
    if title:
        # 链接常把真正的说明放 des，标题只是站点名
        if not desc or desc == title or len(title) >= 12:
            return title
        return f"{title}：{desc[:60]}"
    if desc:
        return desc
    # 取不到结构：标明类型并截断，避免整段 XML 进库
    return f"[{tname}] {re.sub(r'<[^>]+>', '', raw)[:100].strip()}".strip()


def _clean_content(raw: str, tname: str, kind: str, chat_key: str) -> str:
    text = raw or ""
    if _APPMSG_RE.search(text):
        text = _appmsg_text(text, tname)
    # 群聊：剥掉「发言人 wxid:」前缀（私聊不会有，误剥会吃掉正常正文）
    if chat_key.endswith("@chatroom"):
        text = _ROOM_PREFIX_RE.sub("", text, count=1)
    return text

DEFAULTS = {
    "version": 1,
    "whitelist": [],            # 空列表 = 不过滤（全部会话）
    "poll_interval": 30,        # 采集器轮询间隔秒（面板可调，1-600；热重载）
    "familysql_url": "",
    "familysql_token": "",
    "familysql_enabled": True,
    # 对齐 master：batch=1 表示收到即投（纯中转攒批没有语义价值）；
    # 提高 batch 只会在采集延迟之上再叠一层等待，面板会显示投递滞后。
    "inbox_batch_size": 1,
    "inbox_flush_interval": 3,  # 仅 batch>1 时生效；不足一批时最多等 N 秒
    "inbox_queue_max": 5000,
}


def config_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def queue_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / QUEUE_FILENAME


def queue_entry(line: str) -> tuple[str | None, dict | None]:
    """解析队列一行 → (key, item)；坏行返回 (None, None)。

    兼容两种格式：
      - 本端 `{"v":1,"key":...,"item":{...}}`
      - master 的裸 item 行（`{source/source_id/...}`，无 key/item 包装）
    """
    try:
        obj = json.loads(line)
    except ValueError:
        return None, None
    if not isinstance(obj, dict):
        return None, None
    if isinstance(obj.get("item"), dict):
        item = obj["item"]
        return str(obj.get("key") or item.get("source_id") or ""), item
    return str(obj.get("source_id") or ""), obj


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
    """消息字典 → familysql inbox 记录（对齐 master _build_inbox_item）。

    账号维度（`account_tag`）由采集器随消息带上；缺省时退回 master 的写法
    （source=wechat、source_id 不带账号前缀），兼容 demo 数据与外部推送。
    """
    chat_key = str(m.get("user", "")).strip()
    if not chat_key:
        return None
    tag = str(m.get("account_tag") or "").strip()
    prefix = f"{tag}-" if tag else ""

    tname = str(m.get("type", "")) or "other"
    kind = _KIND_BY_TYPE.get(tname, "other")
    content = _clean_content(str(m.get("content", "") or ""), tname, kind, chat_key)
    if kind == "text":
        content = content.strip() or f"[{tname}]"
    elif kind == "voice":
        # 语音不解析语义，只留时长占位（familysql 侧以后接转写）
        match = _VOICE_LEN_RE.search(str(m.get("content", "") or ""))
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
        # 其他类型（文件/链接/小程序…）：内容本身常已带占位前缀，
        # 避免拼出 "[文件] [文件] xxx.pdf"
        body = content[:100].strip()
        content = body if body.startswith("[") else f"[{tname}] {body}".strip()
    is_self = 1 if m.get("is_self") else 0
    sender = str(m.get("sender_name") or ("我" if is_self else ""))
    ts = ""
    ct = m.get("create_time")
    if ct:
        try:
            ts = datetime.fromtimestamp(float(ct)).astimezone().isoformat(timespec="seconds")
        except (TypeError, ValueError, OSError, OverflowError):
            ts = ""
    # source：按账号区分。source 是 inbox 契约里唯一能表达「哪个微信号」的字段
    # （没有 account 列）；用程序名（-win）会让同一账号换实现后历史断裂。
    source = f"wechat-{tag}" if tag else "wechat"

    # source_id：服务端 ID 最稳（跨账号/跨重装/跨分片唯一）；
    # 本地库主键必须带 shard 与账号前缀——两个号的库同名、local_id 都从 1 起，
    # 不带前缀会算出一模一样的字符串，单键去重时后到的被静默丢弃。
    local_id = m.get("local_id")
    shard = str(m.get("shard", "") or "0")
    server_id = m.get("server_id")
    if server_id:
        source_id = f"{prefix}srv-{server_id}"
    elif local_id:
        source_id = f"{prefix}local-{shard}-{local_id}"
    else:
        digest = hashlib.sha1(
            f"{chat_key}|{ts}|{sender}|{content}".encode("utf-8", "ignore")).hexdigest()[:16]
        source_id = f"{prefix}hash-{digest}"

    # 会话名：昵称拿不到时上游会回退成 wxid，这里留空让 familysql 用历史名称兜底，
    # 免得会话列表里冒出裸 ID。
    chat_name = str(m.get("user_name", "") or "").strip()
    if chat_name == chat_key:
        chat_name = ""

    return {
        "source": source,
        "source_id": source_id,
        "chat_key": chat_key,
        "chat_name": chat_name,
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
        # 投递串行锁：与 _lock（只保护 _buf 增删）分开，HTTP 在锁内发，
        # 保证同一时刻只有一个 drain，避免重复投递与误删
        self._drain_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = False
        self.stats = {"delivered": 0, "failed": 0, "dropped": 0, "received": 0,
                      "duplicated": 0, "invalid": 0, "bad_lines": 0}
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

    def invalidate_cfg(self) -> None:
        """面板保存配置后立即失效缓存：否则 TTL 内的消息会按旧配置判定为
        「未启用」而不投递，那批消息不会再补（delivery 标 off）。"""
        self._cfg_cache = None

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
            lines.append(json.dumps({"v": 1, "key": key, "item": item}, ensure_ascii=False))
        overflow = max(0, len(lines) - cap)
        if overflow:
            lines = lines[overflow:]
            self.stats["dropped"] += overflow
        # 临时文件名带进程与线程标识：两个 pusher 共用同一个 data_dir 时
        # （测试、或误开两个实例）固定名 .tmp 会互相占用，Windows 直接 WinError 32
        tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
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
                res = self._post_batch([item for _, item in batch])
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
            # familysql 会回传 invalid_ids：这些条目永久无效（时间戳解析不了、
            # kind 不认识…），重试没有意义。必须如实标失败——否则面板显示
            # 「已投递」而实际没入库，等于静默丢消息。
            invalid = set(res.get("invalid_ids") or [])
            bad = 0
            for key, item in batch:
                if item.get("source_id") in invalid:
                    bad += 1
                    self._on_status(key, "failed", "familysql 判为无效条目（不重试）")
                else:
                    self._on_status(key, "ok", "已投递 familysql")
            self.stats["invalid"] += bad
            # delivered 只算真正入池的条数（对齐 master：duplicated 单列，不混进成功）
            if "received" in res or "duplicated" in res:
                self.stats["delivered"] += int(res.get("received") or 0)
                self.stats["duplicated"] += int(res.get("duplicated") or 0)
            else:
                self.stats["delivered"] += len(batch) - bad
            flushed += len(batch) - bad
        with self._lock:
            if not self._buf:
                self._buf_since = None
        return {"flushed": flushed, "queued": queued, "error": error}

    def _retry_disk_queue(self) -> dict:
        """磁盘队列重投：按 key 摘除已处理的行（成功的 + 判无效的），失败与坏行保留。

        不能用「成功 N 条就切掉前 N 行」——队列里只要有一条坏行，条数与行号就错位，
        会留下已投递的行、删掉没投递的行（master 也是按 source_id 集合剔除的）。
        """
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
        entries: list[tuple[str, dict]] = []
        bad_lines = 0
        for ln in lines:
            key, item = queue_entry(ln)
            if item is None:
                bad_lines += 1      # 坏行原样保留，不投递也不删（留给人工）
                continue
            entries.append((key or "", item))
        self.stats["bad_lines"] = bad_lines
        ok_n = 0
        error = ""
        done_keys: set[str] = set()   # 成功 + 判无效，都算「已处理」
        for i in range(0, len(entries), batch_size):
            batch = entries[i:i + batch_size]
            if not batch:
                continue
            try:
                res = self._post_batch([it for _, it in batch])
            except Exception as e:
                error = str(e)[:200]
                for key, _ in batch:
                    self._on_status(key, "queued", f"重投失败: {error}")
                break
            invalid = set(res.get("invalid_ids") or [])
            for key, item in batch:
                if item.get("source_id") in invalid:
                    # 永久无效：必须摘除，否则每轮都重投同一批、永远失败
                    self.stats["invalid"] += 1
                    self._on_status(key, "failed", "familysql 判为无效条目（不重试）")
                else:
                    ok_n += 1
                    self._on_status(key, "ok", "落盘队列重投成功")
                if key:
                    done_keys.add(key)
            self.stats["duplicated"] += int(res.get("duplicated") or 0)
        if done_keys:
            keep: list[str] = []
            for ln in lines:
                key, item = queue_entry(ln)
                if key and key in done_keys:
                    continue
                keep.append(ln)
            tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            tmp.write_text("\n".join(keep) + ("\n" if keep else ""), encoding="utf-8")
            os.replace(tmp, p)
            self.stats["delivered"] += ok_n
        if error:
            self.last_error = error
        return {"retried": ok_n, "error": error}

    def drain(self) -> dict:
        """立即投递：先重试磁盘队列，再冲缓冲。/api/flush-now 与 worker 共用。

        必须整体串行：两个线程同时 drain 会各自取到同一批，
        后完成的一方 `del _buf[:len(batch)]` 删掉的是「当前头部」（已换人），
        导致重复投递、以及未发送的条目被删除（实测 30 条丢过 10 条）。
        """
        with self._drain_lock:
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
        last_queue_scan = 0.0
        while not self._stop:
            cfg = self._cfg()
            # batch=1 时 enqueue 会直接唤醒，这里用不到等待；仅攒批时才生效
            flush_iv = max(1, int(cfg["inbox_flush_interval"]) or 3)
            with self._lock:
                due = (self._buf_since is not None
                       and time.time() - self._buf_since >= flush_iv)
            # 缓冲空时也要定期扫一次磁盘队列：否则 familysql 恢复后，
            # 落盘的那批要等到「下一条新消息」触发 enqueue 才会重投
            scan = (time.time() - last_queue_scan >= QUEUE_SCAN_INTERVAL)
            if due or scan or self._wake.is_set():
                self._wake.clear()
                if self.configured():
                    try:
                        self.drain()
                    except Exception as e:  # worker 永不退出
                        self.last_error = str(e)[:200]
                last_queue_scan = time.time()
            self._wake.wait(timeout=2)

    def shutdown(self) -> None:
        self._stop = True
        self._wake.set()
