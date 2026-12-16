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

多端分流（`routes`）：同一份消息可按会话投往不同分析端。
- 一条消息的目标端由 `route_targets()` 在**入队时**判定并固化，之后改配置不影响在途消息；
- 命中几条路由就投几个端（手动分配的「多端」= 同一 chat_key 出现在多条路由里），
  每个端各自攒批、各自失败重试、各自计队列上限——一端挂掉不拖累另一端；
- 未命中任何路由时由 `route_default` 决定：`default` 投顶层 familysql_url（默认），`drop` 不投；
- `routes` 为空数组时完全走单端老路径，行为与改造前一致。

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
    "inbox_queue_max": 5000,    # **每个端**的上限（多端时总量 = 端数 × 该值）
    # 多端分流：每条 {"name","chats","keywords","url","token","enabled"}
    # chats 是 chat_key 精确匹配（wxid_xxx / xxx@chatroom / filehelper），
    # keywords 是对 chat_name 的包含匹配（会话改名/未采集到昵称时兜底）。
    "routes": [],
    # 未命中任何路由：default = 投顶层 familysql_url；drop = 只进面板不投递
    "route_default": "default",
}

# 默认端（顶层 familysql_url）在队列与状态里的标识：空字符串，显示名「默认」
DEFAULT_TARGET = ""


def config_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def queue_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / QUEUE_FILENAME


def queue_entry(line: str) -> tuple[str | None, dict | None, str]:
    """解析队列一行 → (key, item, target)；坏行返回 (None, None, "")。

    兼容三种格式：
      - 本端 v2 `{"v":2,"key":..,"t":"家庭","item":{...}}`（`t` 缺省 = 默认端）
      - 本端 v1 `{"v":1,"key":..,"item":{...}}`（升级前落盘，无端信息）
      - master 的裸 item 行（`{source/source_id/...}`，无 key/item 包装）
    """
    try:
        obj = json.loads(line)
    except ValueError:
        return None, None, ""
    if not isinstance(obj, dict):
        return None, None, ""
    if isinstance(obj.get("item"), dict):
        item = obj["item"]
        return (str(obj.get("key") or item.get("source_id") or ""), item,
                str(obj.get("t") or DEFAULT_TARGET))
    return str(obj.get("source_id") or ""), obj, DEFAULT_TARGET


def target_label(target: str) -> str:
    """端标识 → 人能看懂的显示名（日志 / 面板 / 投递状态）。"""
    return target or "默认"


def route_targets(cfg: dict[str, Any], item: dict[str, Any]) -> list[str]:
    """该消息要投的端列表（入队时判定一次，之后固化在队列条目里）。

    先按 `chats` 精确命中，再按 `keywords` 匹配 `chat_name` 兜底；
    命中几条路由就投几个端——这就是「手动分配多端」：想在两个分析端都看到某个群，
    就在两条路由里都挂上该 chat_key，不需要额外的 fanout 开关。

    全部未命中时：`route_default=default` → 投顶层端（返回 `[""]`）；`drop` → 空列表。
    """
    chat_key = str(item.get("chat_key") or "")
    chat_name = str(item.get("chat_name") or "")
    out: list[str] = []
    for r in cfg.get("routes") or []:
        if not isinstance(r, dict) or not r.get("enabled", True):
            continue
        name = str(r.get("name") or "")
        # 没有地址的端投不出去，视同停用（面板允许先填名字再补地址）
        if not name or not str(r.get("url") or "").strip() or name in out:
            continue
        hit = chat_key in (r.get("chats") or [])
        if not hit and chat_name:
            hit = any(k and k in chat_name for k in (r.get("keywords") or []))
        if hit:
            out.append(name)
    if out:
        return out
    if (str(cfg.get("route_default") or "default") == "default"
            and str(cfg.get("familysql_url") or "").strip()):
        return [DEFAULT_TARGET]
    return []


def endpoint(cfg: dict[str, Any], target: str) -> tuple[str, str]:
    """端标识 → (url, token)。

    路由被删除/改名后，在途队列里的 target 会查不到：此时回退到顶层默认端，
    宁可投错端也不要静默丢（`_save_to_queue`/`_retry_disk_queue` 已按端隔离，
    回退只影响这一条的目标地址）。
    """
    url = str(cfg.get("familysql_url") or "").strip().rstrip("/")
    token = str(cfg.get("familysql_token") or "")
    if not target:
        return url, token
    for r in cfg.get("routes") or []:
        if isinstance(r, dict) and str(r.get("name") or "") == target:
            return str(r.get("url") or "").strip().rstrip("/"), str(r.get("token") or "")
    return url, token


def has_route(cfg: dict[str, Any], target: str) -> bool:
    """target 是否仍是一条有效路由（用于「回退默认端」时给面板一条明确提示）。"""
    if not target:
        return True
    return any(isinstance(r, dict) and str(r.get("name") or "") == target
               for r in cfg.get("routes") or [])


def _trim_queue(lines: list[str], cap: int, stats: dict[str, Any] | None = None) -> list[str]:
    """按端裁剪队列：每个 target 各自保留最新 cap 条，坏行单独一组最多 200 条。

    不能用全局 cap：一个端长期不可达会把它自己的队列撑满，然后开始吃掉
    其他端待投的行——那等于「工作端挂掉，家庭端的消息被丢」。
    """
    groups: dict[str, list[str]] = {}
    for ln in lines:
        _key, item, target = queue_entry(ln)
        g = "__bad__" if item is None else target
        groups.setdefault(g, []).append(ln)
    out: list[str] = []
    dropped = 0
    for g, ls in groups.items():
        limit = 200 if g == "__bad__" else cap
        if len(ls) > limit:
            dropped += len(ls) - limit
            ls = ls[-limit:]
        out.extend(ls)
    if stats is not None and dropped:
        stats["dropped"] = stats.get("dropped", 0) + dropped
    return out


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


# 面板每 5 秒轮询 /api/stats 与 /api/config，二者都会走 load_config 读盘。
# 配置不常变，这里给「读」加一层 (mtime_ns, size) → 结果 的模块级缓存；
# 写（save_config 用 os.replace）会改变 mtime，下次读取自动失效。返回的是
# 一份拷贝，调用方改动不影响缓存；代价是每次多一次浅拷贝（配置很小）。
_cfg_read_cache: dict[str, tuple[tuple[int, int], dict[str, Any]]] = {}


def load_config_cached(data_dir: str | Path) -> dict[str, Any]:
    """带文件 mtime 缓存的 load_config：读侧高频调用（面板轮询）免去每 5 秒读盘。"""
    p = config_path(data_dir)
    key = str(Path(data_dir))
    try:
        sig = (p.stat().st_mtime_ns, p.stat().st_size)
    except OSError:
        sig = (0, 0)
    cached = _cfg_read_cache.get(key)
    if cached is not None and cached[0] == sig:
        return dict(cached[1])
    cfg = load_config(data_dir)
    _cfg_read_cache[key] = (sig, cfg)
    return dict(cfg)


def invalidate_config_cache(data_dir: str | Path) -> None:
    """配置保存后失效读缓存（os.replace 已改 mtime，本函数是双保险，防同 ns 写入）。"""
    _cfg_read_cache.pop(str(Path(data_dir)), None)


# 配置写串行锁：启动时 worker 线程与「首次读配置」可能同时写 config.json
# （都不存在 → 各自 save_config 写默认值）。Windows 上 os.replace 目标被另一
# 线程同时替换会 PermissionError，这里强制串行，消除启动竞态。
_config_write_lock = threading.Lock()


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
    merged["routes"] = _validate_routes(merged.get("routes"))
    rd = str(merged.get("route_default") or "default").strip()
    if rd not in ("default", "drop"):
        raise ConfigError("route_default 取值 default（未命中投默认端）/ drop（不投）")
    merged["route_default"] = rd
    p = config_path(data_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    # 写盘全程持锁：启动时 worker 线程与首次读配置会并发 save_config（都写默认值），
    # Windows 上 os.replace 目标被另一线程同时替换会 PermissionError，必须串行。
    with _config_write_lock:
        # 临时名带进程/线程标识：两个保存请求并发时固定 .tmp 会互相占用（Windows WinError 32）
        tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, p)
    return merged


def _validate_routes(raw: Any) -> list[dict[str, Any]]:
    """校验并规整 `routes`（面板整表保存，逐条把关）。

    名称同时是配置键、队列里的端标识、投递状态的显示名，因此必须唯一非空，
    且不能占用保留名「默认」（指顶层 familysql_url 那个端）。
    """
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ConfigError("routes 必须是数组")
    if len(raw) > 20:
        raise ConfigError("routes 最多 20 条")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for r in raw:
        if not isinstance(r, dict):
            raise ConfigError("routes 每项必须是对象")
        name = str(r.get("name") or "").strip()
        if not name:
            raise ConfigError("分流名称不能为空")
        if len(name) > 32:
            raise ConfigError(f"分流名称最长 32 字：{name[:12]}…")
        if name == "默认":
            raise ConfigError("「默认」是保留名（指顶层服务地址），请换一个")
        if name in seen:
            raise ConfigError(f"分流名称重复：{name}")
        seen.add(name)
        url = str(r.get("url") or "").strip().rstrip("/")
        if url and not (url.startswith("http://") or url.startswith("https://")):
            raise ConfigError(f"分流「{name}」的地址必须以 http:// 或 https:// 开头")
        chats = r.get("chats") or []
        if not isinstance(chats, list) or any(not isinstance(x, str) for x in chats):
            raise ConfigError(f"分流「{name}」的会话列表必须是字符串数组")
        chats = [x.strip() for x in chats if x.strip()]
        if len(chats) > 200:
            raise ConfigError(f"分流「{name}」最多 200 个会话")
        kws = r.get("keywords") or []
        if not isinstance(kws, list) or any(not isinstance(x, str) for x in kws):
            raise ConfigError(f"分流「{name}」的关键词必须是字符串数组")
        kws = [x.strip() for x in kws if x.strip()][:20]
        out.append({"name": name, "chats": chats, "keywords": kws, "url": url,
                    "token": str(r.get("token") or "").strip(),
                    "enabled": bool(r.get("enabled", True))})
    return out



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
    """缓冲 → 按端批量 POST → 失败落盘 jsonl → 自动重试。

    线程模型：后台 worker 每秒检查「达到批量大小 / 超过最长等待 / flush 事件」；
    /api/flush-now 直接在请求线程同步 drain（对齐 master flush_now_sync）。
    on_status(key, target, status, detail) 由桥回调更新消息的**分端**投递状态。

    多端：缓冲按 target 分桶，每桶独立取批/投递/落盘/裁剪，互不阻塞。
    """

    def __init__(self, data_dir: str | Path,
                 on_status: Callable[[str, str, str, str], None]):
        self.data_dir = Path(data_dir)
        self._on_status = on_status
        # 按端分桶：{target: [(msg_key, inbox_item)]}。分桶而不是单个大 list，
        # 是为了让一端不可达时只有它自己的桶堆积，其他端照常投递。
        self._buf: dict[str, list[tuple[str, dict]]] = {}
        self._buf_since: dict[str, float] = {}
        self._lock = threading.Lock()
        # 投递串行锁：与 _lock（只保护 _buf 增删）分开，HTTP 在锁内发，
        # 保证同一时刻只有一个 drain，避免重复投递与误删
        self._drain_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = False
        self.stats = {"delivered": 0, "failed": 0, "dropped": 0, "received": 0,
                      "duplicated": 0, "invalid": 0, "bad_lines": 0}
        # 分端计数：{target: {delivered/failed/duplicated/queued}}，面板与排查用
        self.by_target: dict[str, dict[str, int]] = {}
        self.last_error = ""
        # queue_rows 缓存：(mtime_ns, size) → 行数。面板每 5 秒查一次，
        # 队列文件通常不存在或没变化，没必要每次把整个 jsonl 读进内存数一遍。
        self._qr_lock = threading.Lock()
        self._qr_sig: tuple[int, int] | None = None
        self._qr_n = 0
        # 配置缓存（TTL 1 秒）：入库时每条消息都要判断「是否已配置/批量多大」，
        # 原来每条都读一次 config.json（约 0.2ms × N）。面板保存后 ≤1 秒生效。
        self._cfg_cache: tuple[float, dict[str, Any]] | None = None
        # 按端故障退避：target → 该端持续不可达后的冷却截止时间戳（epoch 秒）。
        # 冷却期内该端直接落盘排队，不再每条新消息都去等 15s 超时（故障放大）。
        # _fail_streak：连续失败轮次（成功即归零），退避指数按它算，与累计失败条数无关。
        self._cooldown: dict[str, float] = {}
        self._fail_streak: dict[str, int] = {}
        # 连接复用：requests.Session 维持 HTTP keep-alive（HTTPS 含 TLS 会话复用）。
        # 只在 _drain_lock 串行保护的投递路径里使用，避免跨线程并发复用同一连接。
        self._session = requests.Session() if requests is not None else None
        self._thread = threading.Thread(target=self._worker, daemon=True, name="familysql-push")
        self._thread.start()

    # ---- 状态与入队 ----

    def _cfg(self, ttl: float = 1.0) -> dict[str, Any]:
        """带 TTL 的配置读取：热重载延迟 ≤ttl 秒，换来批量入库不再每行读一次文件。

        底层用 load_config_cached（按文件 mtime/size 缓存）：worker 每 2 秒醒一次，
        原来每次都会真正读 config.json（每天约 4.3 万次），现在文件没变时零读盘。
        """
        now = time.time()
        c = self._cfg_cache
        if c is not None and now - c[0] < ttl:
            return c[1]
        cfg = load_config_cached(self.data_dir)
        self._cfg_cache = (now, cfg)
        return cfg

    def _bt(self, target: str) -> dict[str, int]:
        """分端计数器（懒创建）。"""
        d = self.by_target.get(target)
        if d is None:
            d = {"delivered": 0, "failed": 0, "duplicated": 0, "queued": 0}
            self.by_target[target] = d
        return d

    def configured(self) -> bool:
        """有任何一个端可投即为已配置：顶层默认端，或任一启用的分流。"""
        cfg = self._cfg()
        if not cfg["familysql_enabled"]:
            return False
        if str(cfg["familysql_url"] or "").strip():
            return True
        return any(isinstance(r, dict) and r.get("enabled", True)
                   and str(r.get("url") or "").strip()
                   for r in cfg.get("routes") or [])

    def invalidate_cfg(self) -> None:
        """面板保存配置后立即失效缓存：否则 TTL 内的消息会按旧配置判定为
        「未启用」而不投递，那批消息不会再补（delivery 标 off）。"""
        self._cfg_cache = None
        invalidate_config_cache(self.data_dir)

    def targets_for(self, item: dict[str, Any]) -> list[str]:
        """该消息的目标端（也供 /api/chats 展示归属，避免面板自己再算一遍）。"""
        return route_targets(self._cfg(), item)

    def enqueue(self, key: str, item: dict[str, Any]) -> list[str]:
        """按会话分流入桶，返回目标端列表（空 = 未匹配任何端，不投递）。"""
        self.stats["received"] += 1
        cfg = self._cfg()
        targets = route_targets(cfg, item)
        if not targets:
            return []
        need = max(1, int(cfg["inbox_batch_size"]))
        wake = False
        with self._lock:
            for t in targets:
                bucket = self._buf.setdefault(t, [])
                bucket.append((key, item))
                self._buf_since.setdefault(t, time.time())
                if len(bucket) >= need:
                    wake = True
        if wake:
            self._wake.set()
        return targets

    def enqueue_to_targets(self, key: str, item: dict[str, Any],
                           targets: list[str]) -> list[str]:
        """把消息按**指定**端入桶（重启恢复 pending 用：只投原目标，不按当前
        分流配置重新判定，避免重启后改了分流导致扩大/缩小投递范围）。

        返回实际入桶的端列表。端名空串 = 默认端。"""
        if not targets:
            return []
        self.stats["received"] += 1
        cfg = self._cfg()
        need = max(1, int(cfg["inbox_batch_size"]))
        wake = False
        ok: list[str] = []
        with self._lock:
            for t in targets:
                bucket = self._buf.setdefault(t, [])
                bucket.append((key, item))
                self._buf_since.setdefault(t, time.time())
                ok.append(t)
                if len(bucket) >= need:
                    wake = True
        if wake:
            self._wake.set()
        return ok

    def buffer_size(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._buf.values())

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

    def _headers(self, target: str = DEFAULT_TARGET) -> dict[str, str]:
        _url, token = endpoint(self._cfg(), target)
        return {"Authorization": f"Bearer {token}"} if token else {}

    def _post_batch(self, items: list[dict], target: str = DEFAULT_TARGET) -> dict:
        cfg = self._cfg()
        url, _token = endpoint(cfg, target)
        if not url:
            # 兜底：路由被删且顶层也没地址，宁可报错落盘也不要 POST 到 "/api/inbox"
            raise RuntimeError(f"端「{target_label(target)}」没有配置地址")
        # 连接复用：优先用共享 Session（keep-alive + TLS 复用），
        # 降级回 requests.post（例如测试环境没装 requests 时已在 drain 前拦掉）。
        if self._session is not None:
            resp = self._session.post(f"{url}/api/inbox", json=items,
                                      headers=self._headers(target), timeout=15)
        else:  # pragma: no cover - requests 缺失时 drain 已提前返回
            resp = requests.post(f"{url}/api/inbox", json=items,
                                 headers=self._headers(target), timeout=15)
        resp.raise_for_status()
        return resp.json() or {}

    def _in_cooldown(self, target: str) -> bool:
        """该端是否处于失败退避期（期间直接落盘，不再反复等超时）。"""
        return time.time() < self._cooldown.get(target, 0.0)

    def _set_cooldown(self, target: str, seconds: float) -> None:
        self._cooldown[target] = time.time() + seconds

    def _clear_cooldown(self, target: str) -> None:
        """投递成功：清冷却并把连续失败轮次归零。

        退避指数必须按「连续失败轮次」算而不是按累计失败条数——
        后者永不重置，运行久了任何一次瞬时失败都会直接进 10 分钟冷却，
        远端明明正常却要排队等 10 分钟才重投。
        """
        self._cooldown.pop(target, None)
        self._fail_streak.pop(target, None)

    def _bump_cooldown(self, target: str) -> float:
        """投递失败：连续失败轮次 +1，按 30s→60s→…→600s 封顶设置冷却。"""
        streak = self._fail_streak.get(target, 0) + 1
        self._fail_streak[target] = streak
        seconds = min(30 * (2 ** min(streak - 1, 6)), 600)
        self._set_cooldown(target, seconds)
        return seconds

    def _save_to_queue(self, target: str, buf: list[tuple[str, dict]]) -> None:
        """投递失败：按端追加磁盘队列（jsonl 一行一条），**每端各自**丢最旧。"""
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
            lines.append(json.dumps({"v": 2, "key": key, "t": target, "item": item},
                                    ensure_ascii=False))
        lines = _trim_queue(lines, cap, self.stats)
        # 临时文件名带进程与线程标识：两个 pusher 共用同一个 data_dir 时
        # （测试、或误开两个实例）固定名 .tmp 会互相占用，Windows 直接 WinError 32
        tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        os.replace(tmp, p)

    def _drop_from_bucket(self, target: str, batch: list[tuple[str, dict]]) -> None:
        """从该端的桶里摘掉已处理条目（按 key 精确摘，不能用切片下标）。"""
        keys = {k for k, _ in batch}
        with self._lock:
            b = self._buf.get(target)
            if not b:
                return
            b[:] = [x for x in b if x[0] not in keys]
            if not b:
                self._buf.pop(target, None)
                self._buf_since.pop(target, None)

    def _drain_locked_buffer(self) -> dict:
        """逐端取批投递；成功 ok，失败落盘 queued。返回摘要。

        端与端互不影响：某一端抛错只 `break` 它自己的循环，
        其余端照常投完——否则一个分析端挂掉会把所有端一起堵住。
        """
        cfg = self._cfg()
        batch_size = max(1, int(cfg["inbox_batch_size"]))
        flushed = queued = 0
        errors: list[str] = []
        with self._lock:
            targets = list(self._buf.keys())
        for target in targets:
            label = target_label(target)
            # 故障退避：该端刚失败过且还在冷却期，不再每条新消息都等 15s 超时。
            # 但缓冲里的旧条目已落盘到队列，这里直接把「新入队」也落盘排队，
            # 交给 20s 一次的队列扫描在退避结束后统一重投。
            if self._in_cooldown(target):
                with self._lock:
                    pending = list(self._buf.get(target) or [])
                if pending:
                    self._save_to_queue(target, pending)
                    self._drop_from_bucket(target, pending)
                    for key, _ in pending:
                        self._on_status(key, target, "queued",
                                        f"目标端退避中（{label}），落盘等待重投")
                    self.stats["failed"] += len(pending)
                    bt = self._bt(target)
                    bt["failed"] += len(pending)
                    bt["queued"] += len(pending)
                    queued += len(pending)
                continue
            while True:
                with self._lock:
                    batch = (self._buf.get(target) or [])[:batch_size]
                if not batch:
                    with self._lock:
                        if not self._buf.get(target):
                            self._buf.pop(target, None)
                            self._buf_since.pop(target, None)
                    break
                label = target_label(target)
                try:
                    res = self._post_batch([item for _, item in batch], target)
                except Exception as e:
                    error = str(e)[:200]
                    self.last_error = f"[{label}] {error}"
                    # 进入退避：连续失败时按指数拉长冷却（30s→60s→120s…封顶 10 分钟），
                    # 避免每条新消息都触发一次 15s 网络超时（故障放大）。
                    self._bump_cooldown(target)
                    # 失败时把**该端整个桶**落盘，而不是只落这一批：
                    # 反正是「失败即停该端」，留在内存里的那几条等不到下次 drain，
                    # 进程一退出就丢了；落盘后重投顺序也不变。
                    with self._lock:
                        pending = list(self._buf.get(target) or [])
                    self._save_to_queue(target, pending)
                    self._drop_from_bucket(target, pending)
                    for key, _ in pending:
                        self._on_status(key, target, "queued",
                                        f"投递失败落盘（{label}）: {error}")
                    self.stats["failed"] += len(pending)
                    bt = self._bt(target)
                    bt["failed"] += len(pending)
                    bt["queued"] += len(pending)
                    queued += len(pending)
                    errors.append(f"{label}: {error}")
                    break  # 只停该端，其他端继续
                # 投递成功：清除该端退避，恢复即时投递
                self._clear_cooldown(target)
                self._drop_from_bucket(target, batch)
                # familysql 会回传 invalid_ids：这些条目永久无效（时间戳解析不了、
                # kind 不认识…），重试没有意义。必须如实标失败——否则面板显示
                # 「已投递」而实际没入库，等于静默丢消息。
                invalid = set(res.get("invalid_ids") or [])
                bad = 0
                for key, item in batch:
                    if item.get("source_id") in invalid:
                        bad += 1
                        self._on_status(key, target, "failed",
                                        f"已判为无效条目（{label}，不重试）")
                    else:
                        self._on_status(key, target, "ok", f"已投递 {label}")
                self.stats["invalid"] += bad
                # delivered 只算真正入池的条数（对齐 master：duplicated 单列，不混进成功）
                if "received" in res or "duplicated" in res:
                    got = int(res.get("received") or 0)
                    dup = int(res.get("duplicated") or 0)
                else:
                    got, dup = len(batch) - bad, 0
                self.stats["delivered"] += got
                self.stats["duplicated"] += dup
                bt = self._bt(target)
                bt["delivered"] += got
                bt["duplicated"] += dup
                if bad:
                    bt["failed"] += bad
                flushed += len(batch) - bad
        return {"flushed": flushed, "queued": queued, "error": "; ".join(errors)[:200]}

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
        entries: list[tuple[str, dict, str]] = []
        bad_lines = 0
        for ln in lines:
            key, item, target = queue_entry(ln)
            if item is None:
                bad_lines += 1      # 坏行原样保留，不投递也不删（留给人工）
                continue
            entries.append((key or "", item, target))
        self.stats["bad_lines"] = bad_lines
        ok_n = 0
        errors: list[str] = []
        # 已处理 = 成功 + 判无效。键必须是 (端, key)：同一条消息 fanout 到两个端时
        # key 相同、只是 `t` 不同，单用 key 会把另一端的待投行一起删掉。
        done: set[tuple[str, str]] = set()
        groups: dict[str, list[tuple[str, dict, str]]] = {}
        for e in entries:
            groups.setdefault(e[2], []).append(e)
        for target, items in groups.items():
            label = target_label(target)
            if not has_route(cfg, target):
                # 路由被删/改名：回退默认端（endpoint 已兜底），但要在状态里说清楚
                label += "（原路由已不存在，改投默认端）"
            # 退避期内不重投该端：20s 一次的队列扫描会不断尝试，
            # 若不加冷却，每条待投都会串行等 15s 超时，CPU/网络等待被反复放大。
            if self._in_cooldown(target):
                continue
            for i in range(0, len(items), batch_size):
                batch = items[i:i + batch_size]
                if not batch:
                    continue
                try:
                    res = self._post_batch([it for _, it, _ in batch], target)
                except Exception as e:
                    error = str(e)[:200]
                    self.last_error = f"[{label}] {error}"
                    self._bump_cooldown(target)
                    for key, _, _t in batch:
                        self._on_status(key, target, "queued", f"重投失败（{label}）: {error}")
                    errors.append(f"{label}: {error}")
                    break   # 只停该端
                self._clear_cooldown(target)
                invalid = set(res.get("invalid_ids") or [])
                for key, item, _t in batch:
                    if item.get("source_id") in invalid:
                        # 永久无效：必须摘除，否则每轮都重投同一批、永远失败
                        self.stats["invalid"] += 1
                        self._bt(target)["failed"] += 1
                        self._on_status(key, target, "failed",
                                        f"已判为无效条目（{label}，不重试）")
                    else:
                        ok_n += 1
                        self._bt(target)["delivered"] += 1
                        self._on_status(key, target, "ok", f"落盘队列重投成功（{label}）")
                    if key:
                        done.add((target, key))
                dup = int(res.get("duplicated") or 0)
                self.stats["duplicated"] += dup
                self._bt(target)["duplicated"] += dup
        if done:
            keep: list[str] = []
            for ln in lines:
                key, item, target = queue_entry(ln)
                if key and (target, key) in done:
                    continue
                keep.append(ln)
            tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            tmp.write_text("\n".join(keep) + ("\n" if keep else ""), encoding="utf-8")
            os.replace(tmp, p)
            self.stats["delivered"] += ok_n
        return {"retried": ok_n, "error": "; ".join(errors)[:200]}

    def drain(self) -> dict:
        """立即投递：先重试磁盘队列，再冲缓冲。/api/flush-now 与 worker 共用。

        必须整体串行：两个线程同时 drain 会各自取到同一批，
        后完成的一方删除的是「当前头部」（已换人），
        导致重复投递、以及未发送的条目被删除（实测 30 条丢过 10 条）。
        """
        with self._drain_lock:
            if not self.configured():
                with self._lock:
                    n = len(self._buf)
                return {"flushed": 0, "retried": 0, "queued": n,
                        "error": "familysql 未配置，仅记录不投递"}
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

    def test_connection(self, target: str | None = None) -> dict[str, Any]:
        """管理台连接测试：GET /api/metadata（对齐 master test_familysql）。

        target 为空 → 测顶层默认端；否则测同名分流端。
        """
        cfg = self._cfg()
        target = target or DEFAULT_TARGET
        url, token = endpoint(cfg, target)
        label = target_label(target)
        if not url:
            return {"ok": False, "detail": f"「{label}」未配置地址"}
        if requests is None:
            return {"ok": False, "detail": "requests 未安装"}
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        try:
            resp = requests.get(f"{url}/api/metadata", headers=headers, timeout=10)
            if resp.status_code == 200:
                data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
                people = data.get("people") if isinstance(data, dict) else None
                n = len(people) if isinstance(people, list) else "?"
                return {"ok": True, "detail": f"「{label}」ok（连接成功，人物数 {n}）"}
            detail = f"「{label}」HTTP {resp.status_code}" + ("（401 = token 不对）" if resp.status_code == 401 else "")
            return {"ok": False, "detail": detail}
        except Exception as e:
            return {"ok": False, "detail": f"「{label}」连接失败: {e}"}

    # ---- 后台 worker ----

    def _worker(self) -> None:
        last_queue_scan = 0.0
        while not self._stop:
            cfg = self._cfg()
            # batch=1 时 enqueue 会直接唤醒，这里用不到等待；仅攒批时才生效
            flush_iv = max(1, int(cfg["inbox_flush_interval"]) or 3)
            now = time.time()
            with self._lock:
                due = any(now - t >= flush_iv for t in self._buf_since.values())
            # 缓冲空时也要定期扫一次磁盘队列：否则 familysql 恢复后，
            # 落盘的那批要等到「下一条新消息」触发 enqueue 才会重投
            scan = (now - last_queue_scan >= QUEUE_SCAN_INTERVAL)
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
        """停止后台 worker：置停止位唤醒，等它退出（不在这里 drain，
        否则远端不可达时会在退出路径上卡 15s×N 次超时，把停止流程拖死）。

        缓冲持久化由 persist_buffer() 单独负责（stop 流程先调它）。
        """
        self._stop = True
        self._wake.set()
        try:
            self._thread.join(timeout=3)
        except Exception:
            pass

    def persist_buffer(self) -> None:
        """把内存投递缓冲里尚未投出的消息落盘到队列（优雅停止用）。

        不在退出时发网络（远端不可达会卡住停止）；只把 pending 从内存搬到
        JSONL，重启后由队列扫描自动重投。下一条新消息（或 flush-now）也会触发。
        """
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                pass
        # 与 worker 的 drain 抢同一把锁：避免「正在 drain 写队列」与「这里写队列」
        # 并发 os.replace 同一文件（Windows PermissionError / 覆盖丢行）。
        with self._drain_lock:
            with self._lock:
                targets = list(self._buf.keys())
                snapshot = {t: list(self._buf.get(t) or []) for t in targets}
            for target, buf in snapshot.items():
                if not buf:
                    continue
                self._save_to_queue(target, buf)
                self._drop_from_bucket(target, buf)
                for key, _ in buf:
                    self._on_status(key, target, "queued",
                                    f"停止时缓冲落盘（{target_label(target)}），重启后重投")
