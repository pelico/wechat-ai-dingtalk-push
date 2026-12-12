"""
纯桥插件（只读）：微信消息 → familysql 资料池（inbox）。

设计原则（对应方案红线）：
- 只消费消息，绝不调用任何 RPA 写操作（不发消息、不点击）。
- 桥只回答"发了什么"：不过滤内容、不分段、不分析——分段与归纳都在 familysql
  的资料池之后进行（每日 LLM 归纳任务）。
- 单字消息（"滚""好"）原样进池；语音/图片/表情带占位符进池，不丢类型。
- 投递失败落本地磁盘队列（jsonl），按容量上限保留、择机重试。
- AI 分析与钉钉推送出口全部在 familysql（live_reply + 通知出口）。
- 任何异常都不能中断主插件链（self-msg / block-empty-room 继续工作）。
"""

import asyncio
import hashlib
import json
import logging
import os
import re
import threading
from collections import deque
from datetime import datetime
from typing import TYPE_CHECKING, List, Type

import requests
from pydantic import BaseModel

from wechat_ai_bot.plugins.core.plugin_interface import Plugin, PluginExcuteContext

from .webui import PluginWebUI

if TYPE_CHECKING:
    from wechat_ai_bot.bot import Bot


class DingTalkPushPluginConfig(BaseModel):
    enabled: bool = True
    # 1500：排在 self-msg-plugin(1000) 之前，先记录自己发的消息（我方回复必须进池），
    # 链条到 self-msg 仍会被拦截，AI 回复类插件依然拿不到写权限
    priority: int = 1500

    # ---- 会话白名单（隐私边界留在微信侧）----
    chat_allowlist: List[str] = []  # 群ID/对话ID/显示名；留空 = 不过滤。管理台"会话列表"可一键填入

    # ---- 资料池投递（familysql）----
    familysql_url: str = ""            # 例 http://host.docker.internal:18080；留空=只记录不投递
    familysql_token: str = ""          # familysql 的 APP_TOKEN（未设置则不传）
    inbox_batch_size: int = 1          # 缓冲满 N 条即投递；1 = 收到即投（桥是纯中转，攒批延迟没有语义价值）
    inbox_flush_interval: int = 3      # 兜底秒数（仅当 batch_size>1 时有意义）；失败落盘队列择机重试
    inbox_queue_path: str = "/config/inbox_queue.jsonl"  # 投递失败落盘队列（/config 卷持久化）
    inbox_queue_max: int = 5000        # 磁盘队列容量上限（条），超出丢最旧的

    # ---- 管理台 ----
    ui_port: int = 8200        # 修改后需重启容器生效


class DingTalkPushPlugin(Plugin):
    """收到新消息 → 白名单 → 构造投递记录 → 批量投递 familysql 资料池。零智能。"""

    priority = 1500
    name = "dingtalk-push-plugin"

    # type_name → kind（资料池统一英文类型；未列出的进 other）
    _KIND_BY_TYPE = {
        "文本": "text", "引用消息": "text", "合并转发的聊天记录": "text",
        "语音": "voice",
        "图片": "image",
        "视频": "video", "视频号": "video",
        "表情包": "emoji",
        "系统消息": "system", "拍一拍": "system",
    }
    # 语音 XML 里的时长字段（毫秒）
    _VOICE_LEN_RE = re.compile(r'voicelength="(\d+)"')

    def __init__(self, bot: "Bot" = None):
        super().__init__(bot)
        self.logger = logging.getLogger(self.__class__.__name__)
        # 动态优先级（PluginManager 按 priority 属性排序）
        self.priority = int(self.get_plugin_config("priority", self.priority))
        # requests.Session 复用连接，降低长期挂机开销
        self._session = requests.Session()
        # 消息流水（管理台展示）：内存 ring buffer，最近 500 条
        self.history = deque(maxlen=500)
        # seen=收到 delivered=已投递 duplicated=重复丢弃 skipped=未投递
        # failed=投递失败 queued=磁盘队列水位 dropped=落盘失败丢弃
        self.stats = {"seen": 0, "delivered": 0, "duplicated": 0,
                      "skipped": 0, "failed": 0, "queued": 0, "dropped": 0}
        # 投递缓冲 [(item, rec)]；_flushing 防并发 flush；_flush_task 为延迟计时器
        self._buf: list = []
        self._flushing = False
        self._flush_task = None
        # 磁盘队列读写锁：_save_to_queue（flush 失败路径）与 _retry_queue（补投线程）可能并发
        self._queue_lock = threading.Lock()
        # 启动时尝试清一次历史磁盘队列（familysql 重启后能补投）
        threading.Thread(target=self._retry_queue, daemon=True).start()
        # 启动管理台（独立 daemon 线程，端口改配置需重启容器）
        PluginWebUI(self, int(self.get_plugin_config("ui_port", 8200))).start()

    # ---------- 必须实现的接口 ----------

    def get_plugin_name(self) -> str:
        return self.name

    def get_plugin_description(self) -> str:
        return "纯桥只读插件：白名单内消息原样投递 familysql 资料池，分段与归纳都在 familysql 侧"

    def get_priority(self) -> int:
        return int(self.get_plugin_config("priority", self.priority))

    @classmethod
    def get_plugin_config_schema(cls) -> Type[BaseModel]:
        return DingTalkPushPluginConfig

    async def handle_message(self, context: PluginExcuteContext):
        rec = {"time": "", "sender": "", "target": "", "type": "", "content": "",
               "action": "skipped", "detail": "", "role": "other", "chat_id": ""}
        try:
            message = context.get_message()
            # 会话归属：群聊用群 ID；自己发的私聊消息 contact 是自己，
            # 用框架反查的 session_username（对方 wxid）归到同一场会话；其余用联系人
            chat_id = (message.room.username if message.room else None) \
                or (getattr(message, "session_username", "") if message.is_self else "") \
                or (message.contact.username if message.contact else "") or ""
            rec.update({
                "time": message.str_time,
                "sender": message.real_sender_name or ("我" if message.is_self else ""),
                "target": message.target or "",
                "type": message.type_name,
                "content": str(message.parsed_content)[:300] if message.parsed_content else "",
                "role": "self" if message.is_self else "other",
                "chat_id": chat_id,
            })
            self.stats["seen"] += 1

            # 会话白名单：留空不过滤；非空时只投递命中的会话（ID 或显示名均可）
            allow = [s.strip() for s in self.get_plugin_config("chat_allowlist", []) if s.strip()]
            if allow and chat_id not in allow and rec.get("target") not in allow:
                rec["detail"] = "会话不在白名单"
            else:
                item = self._build_inbox_item(message, chat_id)
                if item is None:
                    rec["detail"] = "无法确定会话，跳过投递"
                else:
                    await self._enqueue(item, rec)
        except Exception as e:
            # 关键：插件自身异常绝不抛出，避免中断消息链
            rec["action"] = "failed"
            rec["detail"] = str(e)[:200]
            self.stats["failed"] += 1
            self.logger.error(f"处理消息时出错: {e}", exc_info=True)
            context.add_error(self.get_plugin_name(), str(e))
        finally:
            self.history.append(rec)

    # ---------- 投递记录构造 ----------

    def _build_inbox_item(self, message, chat_id: str):
        """消息 → 资料池投递记录。不过滤内容：单字消息、语音占位都保留。"""
        chat_key = chat_id or (message.contact.username if message.contact else "")
        if not chat_key:
            return None
        tn = message.type_name
        kind = self._KIND_BY_TYPE.get(tn, "other")
        if kind == "text":
            content = (message.parsed_content or "").strip()
        elif kind == "voice":
            content = self._voice_placeholder(message)
        elif kind == "system":
            content = "[系统] " + (message.parsed_content or "")[:200].strip()
        elif kind in ("image", "video", "emoji"):
            content = f"[{tn}]"
        else:
            content = f"[{tn}] " + (message.parsed_content or "")[:100].strip()
        sender = message.real_sender_name or ("我" if message.is_self else "")
        ts = ""
        if message.create_time:
            ts = datetime.fromtimestamp(message.create_time).astimezone().isoformat(timespec="seconds")
        # source_id：服务器 ID 最稳；本地库主键在分库/重装后可能重复，会被 familysql 去重
        # 静默丢弃，所以只作备选；都没有则按内容合成（幂等去重仍成立）
        if message.server_id:
            source_id = f"srv-{message.server_id}"
        elif message.local_id:
            source_id = f"local-{message.local_id}"
        else:
            digest = hashlib.sha1(
                f"{chat_key}|{ts}|{sender}|{content}".encode("utf-8", "ignore")).hexdigest()[:16]
            source_id = f"hash-{digest}"
        return {
            "source": "wechat",
            "source_id": source_id,
            "chat_key": chat_key,
            "chat_name": message.target or "",
            "sender": sender,
            "is_self": 1 if message.is_self else 0,
            "kind": kind,
            "content": content,
            "msg_ts": ts,
        }

    def _voice_placeholder(self, message) -> str:
        """语音不解析语义，只留时长占位（familysql 侧以后接转写）。"""
        xml = message.parsed_content or ""
        m = self._VOICE_LEN_RE.search(xml)
        if m:
            sec = max(1, round(int(m.group(1)) / 1000))
            return f"[语音 ~{sec}s]"
        return "[语音]"

    # ---------- 批量投递 ----------

    async def _enqueue(self, item: dict, rec: dict):
        url = self.get_plugin_config("familysql_url", "").strip()
        if not url:
            rec["detail"] = "familysql 未配置，仅记录"
            self.stats["skipped"] += 1
            return
        self._buf.append((item, rec))
        rec["action"] = "queued"
        rec["detail"] = f"待投递（缓冲 {len(self._buf)} 条）"
        batch_size = max(1, int(self.get_plugin_config("inbox_batch_size", 20) or 20))
        if len(self._buf) >= batch_size:
            await self._flush()
        elif self._flush_task is None or self._flush_task.done():
            interval = max(5, int(self.get_plugin_config("inbox_flush_interval", 30) or 30))
            self._flush_task = asyncio.get_running_loop().create_task(self._flush_later(interval))

    async def _flush_later(self, delay: int):
        try:
            await asyncio.sleep(delay)
            await self._flush()
        except asyncio.CancelledError:
            pass  # 插件重载

    async def _flush(self):
        """缓冲 → POST /api/inbox；失败整批落盘队列等待重试。"""
        if self._flushing or not self._buf:
            return
        self._flushing = True
        buf, self._buf = self._buf, []
        try:
            result = await asyncio.to_thread(self._post_batch, [it for it, _ in buf])
            invalid_ids = set(result.get("invalid_ids") or [])
            for it, rec in buf:
                if it.get("source_id") in invalid_ids:
                    # familysql 拒收的条目：永久无效（如时间戳无法解析），重试无意义，不标已投递
                    rec["action"] = "failed"
                    rec["detail"] = "familysql 判为无效条目（不重试）"
                else:
                    rec["action"] = "delivered"
                    rec["detail"] = "已投递资料池"
            self.stats["delivered"] += int(result.get("received", 0))
            self.stats["duplicated"] += int(result.get("duplicated", 0))
            self.stats["skipped"] += int(result.get("invalid", 0))
            self.logger.info(
                f"资料池投递完成: 入池 {result.get('received', 0)} 重复 {result.get('duplicated', 0)}"
                + (f" 无效 {result.get('invalid', 0)}" if result.get("invalid") else ""))
            # 成功后择机补投历史队列（不阻塞消息链）
            asyncio.get_running_loop().create_task(asyncio.to_thread(self._retry_queue))
        except Exception as e:
            self._save_to_queue(buf, e)
        finally:
            self._flushing = False
            # 投递进行中到达的新消息不会重触发计时器（旧计时器已 fire 且 done=False 挡住了新建），
            # 缓冲里还压着消息就立刻补一轮 flush，否则要等下一条消息才发，期间重启就丢了
            if self._buf and (self._flush_task is None or self._flush_task.done()):
                self._flush_task = asyncio.get_running_loop().create_task(self._flush_later(1))

    def flush_now_sync(self) -> dict:
        """管理台"立即投递"：同步投递当前缓冲（独立于 bot 事件循环的线程调用）。
        与 bot 循环里的 _flush 并发时最坏情况是重复投递一批，familysql 按消息 ID 去重兜底。"""
        if not self._buf:
            return {"flushed": 0}
        buf, self._buf = self._buf, []
        try:
            result = self._post_batch([it for it, _ in buf])
            invalid_ids = set(result.get("invalid_ids") or [])
            for it, rec in buf:
                if it.get("source_id") in invalid_ids:
                    rec["action"] = "failed"
                    rec["detail"] = "familysql 判为无效条目（不重试）"
                else:
                    rec["action"] = "delivered"
                    rec["detail"] = "已投递资料池（手动触发）"
            self.stats["delivered"] += int(result.get("received", 0))
            self.stats["duplicated"] += int(result.get("duplicated", 0))
            self.stats["skipped"] += int(result.get("invalid", 0))
            self.logger.info(f"手动投递完成: 入池 {result.get('received', 0)}（{len(buf)} 条）")
            return {"flushed": len(buf), "received": int(result.get("received", 0)),
                    "duplicated": int(result.get("duplicated", 0)), "invalid": int(result.get("invalid", 0))}
        except Exception as e:
            self._save_to_queue(buf, e)
            return {"flushed": 0, "queued": len(buf), "error": str(e)[:200]}

    def _post_batch(self, items: list) -> dict:
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        resp = self._session.post(f"{url}/api/inbox", json=items,
                                  headers=self._fs_headers(), timeout=15)
        resp.raise_for_status()
        return resp.json() or {}

    def _save_to_queue(self, buf: list, err: Exception):
        """投递失败：追加磁盘队列（jsonl，一行一条），容量上限丢最旧的。"""
        path = self.get_plugin_config("inbox_queue_path", "/config/inbox_queue.jsonl").strip()
        cap = max(100, int(self.get_plugin_config("inbox_queue_max", 5000) or 5000))
        with self._queue_lock:
            try:
                os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
                existing = []
                if os.path.exists(path):
                    with open(path, "r", encoding="utf-8") as f:
                        existing = [l for l in f if l.strip()]
                merged = existing + [json.dumps(it, ensure_ascii=False) for it, _ in buf]
                overflow = len(merged) - cap
                if overflow > 0:
                    merged = merged[overflow:]
                    self.stats["dropped"] += overflow
                tmp = path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write("\n".join(merged) + ("\n" if merged else ""))
                os.replace(tmp, path)
                self.stats["queued"] = len(merged)
                for _, rec in buf:
                    rec["action"] = "failed"
                    rec["detail"] = f"投递失败已落盘队列（水位 {len(merged)}）"
                self.logger.warning(f"资料池投递失败，已落盘队列（{len(merged)}条）: {err}")
            except Exception as e:
                self.stats["dropped"] += len(buf)
                for _, rec in buf:
                    rec["action"] = "failed"
                    rec["detail"] = f"投递失败且落盘失败，丢弃"
                self.logger.error(f"落盘队列失败，丢弃 {len(buf)} 条: {e}")

    def _retry_queue(self) -> int:
        """补投磁盘队列。只删本次成功投递的条目（按 source_id 对应），
        补投期间新写入的失败消息保留在文件里。返回补投条数。"""
        path = self.get_plugin_config("inbox_queue_path", "/config/inbox_queue.jsonl").strip()
        if not os.path.exists(path):
            return 0
        with self._queue_lock:
            return self._retry_queue_locked(path)

    def _retry_queue_locked(self, path: str) -> int:
        try:
            with open(path, "r", encoding="utf-8") as f:
                lines = [l for l in f if l.strip()]
            if not lines:
                return 0
            items, bad_lines = [], []
            delivered_ids = set()
            for l in lines:
                try:
                    it = json.loads(l)
                    items.append(it)
                    delivered_ids.add(it.get("source_id"))
                except Exception:
                    # 坏行不投递也不删除：留在文件里，避免一条坏行卡死整队
                    bad_lines.append(l)
            if not items:
                return 0
            self._post_batch(items)
            # 成功：重读当前文件，剔除已投递条目对应的行，其余保留
            with open(path, "r", encoding="utf-8") as f:
                current = [l for l in f if l.strip()]
            remaining = []
            for l in current:
                try:
                    sid = json.loads(l).get("source_id")
                except Exception:
                    remaining.append(l)  # 坏行保留
                    continue
                if sid not in delivered_ids:
                    remaining.append(l)
            if bad_lines:
                self.logger.warning(f"磁盘队列存在 {len(bad_lines)} 条坏行，已保留待人工处理")
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write("\n".join(remaining) + ("\n" if remaining else ""))
            os.replace(tmp, path)
            self.stats["queued"] = len(remaining)
            self.stats["delivered"] += len(items)
            self.logger.info(f"磁盘队列补投成功（{len(items)}条，文件余 {len(remaining)} 条）")
            return len(items)
        except Exception as e:
            self.logger.warning(f"磁盘队列补投失败（保留文件下次再试）: {e}")
            return 0

    # ---------- familysql 集成 ----------

    def _fs_headers(self) -> dict:
        token = self.get_plugin_config("familysql_token", "")
        return {"Authorization": f"Bearer {token}"} if token else {}

    def test_familysql(self) -> str:
        """管理台连接测试：GET /api/metadata。"""
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return "未配置 URL"
        try:
            resp = self._session.get(f"{url}/api/metadata", headers=self._fs_headers(), timeout=10)
            if resp.status_code == 200:
                data = resp.json()
                people = data.get("people") if isinstance(data, dict) else None
                n = len(people) if isinstance(people, list) else "?"
                return f"ok（连接成功，人物数 {n}）"
            return f"HTTP {resp.status_code}（401 = token 不对）"
        except Exception as e:
            return f"连接失败: {e}"
