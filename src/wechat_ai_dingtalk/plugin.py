"""
钉钉推送 + LLM 分析插件（只读）。

设计原则（对应方案红线）：
- 只消费消息，绝不调用任何 RPA 写操作（不发消息、不点击）。
- AI 分析结果只推送到钉钉旁路，永远不回流微信输入框。
- 任何异常都不能中断主插件链（self-msg / block-empty-room 继续工作）。
"""

import asyncio
import logging
import re
import time
from collections import deque
from datetime import datetime
from typing import TYPE_CHECKING, List, Type

import requests
from pydantic import BaseModel

from wechat_ai_bot.plugins.core.plugin_interface import Plugin, PluginExcuteContext
from wechat_ai_bot.weixin.message_classes import MessageType

from .webui import PluginWebUI

if TYPE_CHECKING:
    from wechat_ai_bot.bot import Bot


class DingTalkPushPluginConfig(BaseModel):
    enabled: bool = True
    # 1500：排在 self-msg-plugin(1000) 之前，先记录自己发的消息作为上下文，
    # 链条到 self-msg 仍会被拦截，AI 回复类插件依然拿不到写权限
    priority: int = 1500

    # ---- 推送过滤 ----
    include_chatrooms: bool = False   # 是否推送群聊消息
    min_text_length: int = 2          # 短于该长度的消息不推送（"嗯""哦"级别）
    skip_types: List[str] = ["表情包", "音视频通话", "系统消息", "拍一拍"]

    # ---- 角色绑定 ----
    # 本插件是纯桥：消息监听、过滤、上下文整理、投递 familysql 分析。
    # AI 分析与钉钉推送出口全部在 familysql（live_reply + 通知出口）。

    # ---- 角色绑定（分析触发用）----
    role_a_name: str = ""      # A（我方）显示名；A 用小号发言时留空，自动按 self 识别
    role_b_name: str = ""      # B（对方）显示名；设置后仅 B 发言触发分析，其余只记上下文
    multi_roles: List[str] = []  # 多方会话名册（如 ["妻子","孩子"]）：任何人发言触发，输出逐人心态+自省

    # ---- 会话白名单 ----
    chat_allowlist: List[str] = []  # 群ID/对话ID/显示名；留空 = 不过滤。管理台"会话列表"可一键填入

    # ---- 智能降噪 ----
    skip_trivial: bool = True          # 问候/语气词/纯表情：只记上下文，不分析不推送
    trivial_extra: List[str] = []      # 额外闲聊正则（对整条消息 fullmatch，逗号分隔）
    aggregation_mode: str = "smart"    # smart=自适应聚合 / fixed=固定静默窗 / off=每条立即分析
    aggregation_min_wait: int = 8      # 静默等待秒数（smart/fixed 通用）
    aggregation_max_wait: int = 90     # smart 硬顶：对方连珠炮时最长观察时长，到点整批分析

    # ---- familysql 集成（长期跟踪）----
    familysql_url: str = ""                # 例 http://host.docker.internal:18080；留空=关闭集成
    familysql_token: str = ""              # familysql 的 APP_TOKEN（未设置则不传）
    familysql_auto_archive: bool = False   # 触发分析的消息自动投递事实候选（status=raw，待你在 familysql 审核入库）
    familysql_history_limit: int = 10      # 分析时注入同名角色的历史事实条数（0=不注入）
    archive_allowlist: List[str] = []      # 归档白名单：只把这些会话投进事实库；留空=跟随推送白名单
    archive_min_messages: int = 2          # 归档阈值：触发消息少于该数的批次不入库（合并归档前过滤）

    # ---- 管理台 ----
    ui_port: int = 8200        # 修改后需重启容器生效


class DingTalkPushPlugin(Plugin):
    """收到新消息 → 过滤 → 投递 familysql 分析（分析+推送都在 familysql 侧完成）。"""

    priority = 1500
    name = "dingtalk-push-plugin"

    def __init__(self, bot: "Bot" = None):
        super().__init__(bot)
        self.logger = logging.getLogger(self.__class__.__name__)
        # 动态优先级（PluginManager 按 priority 属性排序）
        self.priority = int(self.get_plugin_config("priority", self.priority))
        # requests.Session 复用连接，降低长期挂机开销
        self._session = requests.Session()
        # 消息流水（管理台展示 + LLM 上下文）：内存 ring buffer，最近 500 条
        self.history = deque(maxlen=500)
        self.stats = {"seen": 0, "pushed": 0, "skipped": 0, "failed": 0}
        # 智能降噪：每会话聚合批次 {chat_id: {msgs, started, last, task}}
        self._bursts = {}
        # 启动管理台（独立 daemon 线程，端口改配置需重启容器）
        PluginWebUI(self, int(self.get_plugin_config("ui_port", 8200))).start()

    # ---------- 必须实现的接口 ----------

    def get_plugin_name(self) -> str:
        return self.name

    def get_plugin_description(self) -> str:
        return "只读插件：将新消息过滤后推送钉钉，可选 LLM 生成心态分析与回复建议"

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
            chat_id = (message.room.username if message.room else None) \
                or (message.contact.username if message.contact else "") or ""
            rec.update({
                "time": message.str_time,
                "sender": message.real_sender_name or "",
                "target": message.target or "",
                "type": message.type_name,
                "content": str(message.parsed_content)[:300] if message.parsed_content else "",
                "role": "self" if message.is_self else "other",
                "chat_id": chat_id,
            })
            self.stats["seen"] += 1

            # 会话白名单：留空不过滤；非空时只处理命中的会话（ID 或显示名均可）
            allow = [s.strip() for s in self.get_plugin_config("chat_allowlist", []) if s.strip()]
            if allow and chat_id not in allow and rec.get("target") not in allow:
                rec["detail"] = "会话不在白名单"
            elif message.is_self:
                # 自己发出的消息：只记录为上下文，不推钉钉、不分析。
                # 链条到 self-msg-plugin 仍会被拦截，写权限闸门不变。
                rec["action"] = "self"
                rec["detail"] = "自己发送，已记为上下文"
                # 自己还在连续回复时刷新会话活跃时间，避免批次在争论中途被火化
                b = self._bursts.get(chat_id)
                if b:
                    b["last"] = time.time()
            elif message.is_chatroom and not self.get_plugin_config("include_chatrooms", False):
                rec["detail"] = "群聊未开启推送"
            else:
                # 类型过滤（按中文名过滤，覆盖 MessageType 全部变体）
                skip_types = self.get_plugin_config("skip_types", [])
                if message.type_name in skip_types:
                    rec["detail"] = f"类型过滤: {message.type_name}"
                else:
                    content = message.parsed_content
                    text = content.strip() if isinstance(content, str) else ""
                    if len(text) < self.get_plugin_config("min_text_length", 2):
                        rec["detail"] = "长度过滤"
                    elif self._NON_TEXT_RE.search(text):
                        # 语音/图片/视频等消息 parsed_content 是 XML 原文，无文本可分析，
                        # 放行会把 <voicemsg>/<img> 的 XML 串进分析批次和事实候选
                        rec["detail"] = "非文本消息（语音/图片等），跳过"
                    elif self.get_plugin_config("skip_trivial", True) and self._is_trivial(text):
                        rec["action"] = "trivial"
                        rec["detail"] = "闲聊跳过（已记上下文）"
                        self.stats["skipped"] += 1
                        b = self._bursts.get(chat_id)
                        if b:
                            b["last"] = time.time()
                    else:
                        mode = self.get_plugin_config("aggregation_mode", "smart")
                        fs_url = self.get_plugin_config("familysql_url", "").strip()
                        if mode == "off" or not fs_url:
                            # 立即路径（旧行为）：触发控制 → 投递分析
                            sender = message.real_sender_name or ""
                            b_name = self.get_plugin_config("role_b_name", "")
                            multi_roles = [r.strip() for r in self.get_plugin_config("multi_roles", []) if r.strip()]
                            if b_name:
                                triggered = sender == b_name
                                not_triggered_hint = f"非 B（{b_name}）发言，仅记上下文"
                            elif multi_roles:
                                triggered = sender in multi_roles
                                not_triggered_hint = "不在分析名册，仅记上下文"
                            else:
                                triggered = True
                                not_triggered_hint = ""
                            if not triggered:
                                rec["detail"] = not_triggered_hint
                            elif fs_url:
                                try:
                                    await asyncio.to_thread(
                                        self.analyze_via_familysql,
                                        sender, text, message.target or "", chat_id,
                                    )
                                    rec["action"] = "analyzed"
                                    self.stats["pushed"] += 1
                                except Exception as e:
                                    rec["action"] = "failed"
                                    rec["detail"] = f"familysql 分析失败: {e}"
                                    self.stats["failed"] += 1
                            else:
                                rec["detail"] = "familysql 未配置，仅记录"
                                self.stats["skipped"] += 1
                            # familysql 事实候选投递（status=raw，人工审核入库）
                            if fs_url and triggered and self.get_plugin_config("familysql_auto_archive", False):
                                await asyncio.to_thread(
                                    self.archive_to_familysql,
                                    message.real_sender_name or "", message.target or "", text,
                                    message.create_time,
                                )
                        else:
                            # 聚合路径：先缓冲，静默/硬顶后整批分析（见 _buffer_message）
                            self._buffer_message(rec, chat_id, message, text)
        except Exception as e:
            # 关键：插件自身异常绝不抛出，避免中断消息链
            rec["action"] = "failed"
            rec["detail"] = str(e)[:200]
            self.stats["failed"] += 1
            self.logger.error(f"处理消息时出错: {e}", exc_info=True)
            context.add_error(self.get_plugin_name(), str(e))
        finally:
            self.history.append(rec)

    # ---------- 智能降噪：闲聊跳过 + 自适应聚合 ----------

    _TRIVIAL_RE = re.compile(
        r"(早上+(好)?|中午好|下午+(好)?|晚上+(好)?|早安|午安|晚安|夜安)[呀啊哈~！。？?，、]?"
        r"|你?好[呀啊哈~！。？?，、]?"
        r"|哈喽+|hello+|hi+|hey+|嗨+[~！。？?，、]?"
        r"|[嗯哦噢喔欸诶呃哎呀]+[~！。？?，、]?"
        r"|好[的的滴呀呀嘞耶嘛啊哦噢嗯]?[~！。？?，、]?"
        r"|ok+(ay|kk|k)?|okay|收到|明白|了解|知道了?|要得|成|行+|中"
        r"|[哈呵嘿]+[哈呵嘿~！。]*|嘻嘻|嘿嘿|hhh+|233+|6+"
        r"|拜拜+|bye+|回聊|下次见",
        re.IGNORECASE,
    )
    # 纯符号/emoji/空白（中文字符算 \w，不会被此规则误伤）
    _SYMBOL_ONLY_RE = re.compile(r"[\W_\s]+")
    # 非文本消息（parsed_content 是 XML 原文）：语音/图片/视频/表情细节/系统通知等
    _NON_TEXT_RE = re.compile(
        r"<\?xml|<msg\b|<voicemsg|<img\b|<videomsg|<emoji\b|<sysmsg|<voip",
        re.IGNORECASE,
    )

    def _is_trivial(self, text: str) -> bool:
        t = (text or "").strip()
        if not t:
            return True
        if self._SYMBOL_ONLY_RE.fullmatch(t):
            return True
        if self._TRIVIAL_RE.fullmatch(t):
            return True
        for extra in self.get_plugin_config("trivial_extra", []) or []:
            try:
                if re.fullmatch(str(extra).strip(), t, re.IGNORECASE):
                    return True
            except re.error:
                continue
        return False

    def _buffer_message(self, rec, chat_id, message, text):
        """聚合路径：消息先入批次缓冲，静默/硬顶后整批分析。
        smart：计时器只在批次开始时启动一次，火化时若仍在活跃交流则顺延（硬顶 max_wait），
        避免争论被强行断句；fixed：每条新消息重置静默计时。"""
        mode = self.get_plugin_config("aggregation_mode", "smart")
        min_wait = max(1, int(self.get_plugin_config("aggregation_min_wait", 8)))
        max_wait = max(min_wait, int(self.get_plugin_config("aggregation_max_wait", 90)))
        now = time.time()
        burst = self._bursts.get(chat_id)
        if burst is None:
            burst = {"msgs": [], "started": now, "last": now, "task": None}
            self._bursts[chat_id] = burst
        burst["msgs"].append({
            "rec": rec, "sender": message.real_sender_name or "",
            "text": text, "target": message.target or "",
            "create_time": message.create_time, "is_self": bool(message.is_self),
        })
        burst["last"] = now
        rec["action"] = "buffered"
        rec["detail"] = f"聚合批次中（{mode}模式，{len(burst['msgs'])}条）"
        if burst["task"] is not None:
            if mode == "fixed":
                burst["task"].cancel()
                burst["task"] = None
            else:
                return  # smart：等待既有计时器在火化时决策
        burst["task"] = asyncio.get_running_loop().create_task(
            self._flush_later(chat_id, min_wait, max_wait))

    async def _flush_later(self, chat_id, min_wait, max_wait):
        """聚合计时器：静默 >= min_wait 或批次时长 >= max_wait 时整批分析。
        热聊期间每次火化都顺延观察，硬顶保证争论最多每 max_wait 秒出一次完整分析。"""
        delay = min_wait
        try:
            while True:
                await asyncio.sleep(delay)
                burst = self._bursts.get(chat_id)
                if not burst:
                    return
                now = time.time()
                if now - burst["last"] >= min_wait or now - burst["started"] >= max_wait:
                    return await self._flush_burst(chat_id)
                delay = max(1.0, min_wait)
        except asyncio.CancelledError:
            pass  # fixed 模式重置计时 / 插件重载

    def _trigger_side(self, sender: str) -> bool:
        b_name = self.get_plugin_config("role_b_name", "")
        multi_roles = [r.strip() for r in self.get_plugin_config("multi_roles", []) if r.strip()]
        if b_name:
            return sender == b_name
        if multi_roles:
            return sender in multi_roles
        return True  # 未绑角色：所有对方消息都触发

    async def _flush_burst(self, chat_id):
        burst = self._bursts.pop(chat_id, None)
        if not burst:
            return
        msgs = burst["msgs"]
        non_self = [m for m in msgs if not m["is_self"]]
        trig = [m for m in non_self if self._trigger_side(m["sender"])]
        fs_url = self.get_plugin_config("familysql_url", "").strip()
        target = msgs[-1]["target"]
        try:
            if not trig:
                for m in msgs:
                    m["rec"]["detail"] = "批次内无触发者，仅记上下文"
                self.stats["skipped"] += len(non_self)
            elif not fs_url:
                for m in msgs:
                    m["rec"]["action"] = "skipped"
                    m["rec"]["detail"] = "familysql 未配置，仅记录"
                self.stats["skipped"] += len(non_self)
            else:
                # recent_context 已含批次全部消息（history 在 finally 即时追加）
                output = await asyncio.to_thread(self.analyze_messages, target, chat_id)
                for m in msgs:
                    m["rec"]["action"] = "analyzed"
                    m["rec"]["detail"] = f"聚合批次({len(non_self)}条)分析完成"
                self.stats["pushed"] += len(trig)
                self.logger.info(f"聚合批次分析完成: {target} ({len(non_self)}条)")
                if self.get_plugin_config("familysql_auto_archive", False):
                    # 分级归档（减轻审核负担 + 隔离非家庭会话）：
                    # ① LLM 判【无需回应】的寒暄批次不进事实库
                    # ② 触发消息数达到 archive_min_messages 才归档
                    # ③ archive_allowlist 独立控制归档范围（留空跟随推送白名单）
                    # ④ 整批合并为一条候选，而不是一条消息一条
                    try:
                        first_line = (output or "").split("\n", 1)[0]
                        no_reply = "无需回应" in first_line
                    except Exception:
                        no_reply = False
                    min_n = max(1, int(self.get_plugin_config("archive_min_messages", 2) or 1))
                    allow = [s.strip() for s in self.get_plugin_config("archive_allowlist", []) if s.strip()]
                    if no_reply:
                        self.logger.info("批次判定【无需回应】，跳过事实候选归档")
                        for m in msgs:
                            m["rec"]["detail"] += "；寒暄批次未归档"
                    elif len(trig) < min_n:
                        self.logger.info(f"触发消息 {len(trig)} 条 < 阈值 {min_n}，跳过归档")
                        for m in msgs:
                            m["rec"]["detail"] += f"；触发消息不足 {min_n} 条未归档"
                    elif allow and target not in allow and chat_id not in allow:
                        self.logger.info(f"{target} 不在归档白名单，跳过")
                        for m in msgs:
                            m["rec"]["detail"] += "；不在归档白名单"
                    else:
                        await asyncio.to_thread(self._archive_batch, trig, target)
                        for m in msgs:
                            m["rec"]["detail"] += f"；已合并归档（{len(trig)}条→1条候选）"
        except Exception as e:
            for m in msgs:
                m["rec"]["action"] = "failed"
                m["rec"]["detail"] = f"familysql 分析失败: {e}"
            self.stats["failed"] += 1
            self.logger.error(f"聚合批次分析失败: {e}", exc_info=True)

    # ---------- LLM ----------

    def recent_context(self, target: str, limit: int = 10) -> List[str]:
        """取同一会话最近的双向对话（含自己的回复），按时间顺序返回。
        角色绑定后只保留名册内成员的发言并用角色标注：
        - 设了 B：A/B 双人模式
        - 设了多方名册：自己 + 名册成员
        - 都没设：保留所有发送者"""
        a_name = self.get_plugin_config("role_a_name", "")
        b_name = self.get_plugin_config("role_b_name", "")
        multi_roles = [r.strip() for r in self.get_plugin_config("multi_roles", []) if r.strip()]
        lines = []
        for rec in self.history:
            is_relevant = (
                rec.get("role") == "self"
                or rec.get("action") in ("pushed", "analyzed", "buffered", "trivial")
                or rec.get("detail") == "familysql 未配置，仅记录"
            )
            if not is_relevant or rec.get("action") == "failed":
                continue
            if rec.get("type") not in ("文本", "引用消息"):
                continue
            if target and rec.get("target") != target:
                continue
            sender = rec.get("sender") or ""
            if rec.get("role") == "self" or (a_name and sender == a_name):
                who = "A(我)"
            elif b_name and sender == b_name:
                who = "B(对方)"
            elif multi_roles and sender in multi_roles:
                who = sender
            else:
                who = sender or "对方"
                if a_name or b_name or multi_roles:
                    # 角色绑定/名册模式下，名单外发言不进上下文
                    continue
            lines.append(f"{who}: {(rec.get('content') or '')[:100]}")
        return lines[-limit:]

    def analyze_via_familysql(self, sender: str, content: str, target: str, chat_key: str = "") -> str:
        """立即模式：近期对话 + 触发消息 → familysql live_reply 分析。"""
        messages = self._context_messages(target)
        messages.append({"who": sender or "对方", "text": content})
        return self._post_live(messages, target, chat_key)

    def analyze_messages(self, target: str, chat_key: str = "") -> str:
        """聚合模式：recent_context 已含整个批次，按时间顺序直接投递。"""
        return self._post_live(self._context_messages(target), target, chat_key)

    def _context_messages(self, target: str) -> List[dict]:
        messages = []
        for line in self.recent_context(target):
            who, _, text = line.partition(": ")
            messages.append({"who": who.strip(), "text": text.strip()})
        return messages

    def _post_live(self, messages: List[dict], target: str, chat_key: str = "") -> str:
        """投递 familysql live_reply：分析与钉钉推送出口都在 familysql 侧完成。
        prompt 与 LLM 配置都在 familysql 侧管理（mode_prompts / llm_profiles），
        chat_key 命中 familysql 的对话背景时自动叠加专属背景。"""
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return ""
        # 长期事实（人工确认过的，familysql 的核心资产）
        facts = self.fetch_familysql_context()
        body = {
            "participants": self._analysis_participants(),
            "messages": messages,
            "facts": facts,
            "chat_key": chat_key or target,
            "meta": {"source": "wechat-plugin", "chat": target},
        }
        resp = self._session.post(
            f"{url}/api/analyze/live", json=body, headers=self._fs_headers(), timeout=120,
        )
        resp.raise_for_status()
        return (resp.json() or {}).get("output", "")

    def _analysis_participants(self) -> List[str]:
        """参与者名单：B / 多方名册 / A，供 familysql 侧记录与查询。"""
        b_name = self.get_plugin_config("role_b_name", "")
        multi_roles = [r.strip() for r in self.get_plugin_config("multi_roles", []) if r.strip()]
        a_name = self.get_plugin_config("role_a_name", "")
        if b_name:
            names = [b_name]
        elif multi_roles:
            names = multi_roles
        else:
            names = []
        if a_name:
            names.append(a_name)
        return names or ["我"]

    # ---------- familysql 集成 ----------

    def _fs_headers(self) -> dict:
        token = self.get_plugin_config("familysql_token", "")
        return {"Authorization": f"Bearer {token}"} if token else {}

    def fetch_familysql_context(self) -> List[str]:
        """拉取同名角色的历史事实（人工确认过的），作为 LLM 的长期背景。"""
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        limit = int(self.get_plugin_config("familysql_history_limit", 0) or 0)
        if not url or limit <= 0:
            return []
        b_name = self.get_plugin_config("role_b_name", "")
        multi_roles = [r.strip() for r in self.get_plugin_config("multi_roles", []) if r.strip()]
        a_name = self.get_plugin_config("role_a_name", "")
        if b_name:
            names = [b_name]
        elif multi_roles:
            names = multi_roles
        elif a_name:
            names = [a_name]
        else:
            names = []
        lines, seen = [], set()
        for name in names[:5]:
            try:
                resp = self._session.get(
                    f"{url}/api/events", params={"people": name},
                    headers=self._fs_headers(), timeout=10,
                )
                resp.raise_for_status()
                for ev in (resp.json() or [])[:limit]:
                    line = f"[{str(ev.get('timestamp', ''))[:10]}|{ev.get('valence') or '—'}] {ev.get('content', '')[:100]}"
                    if line in seen:
                        continue
                    seen.add(line)
                    lines.append(f"({name}) {line}")
            except Exception as e:
                self.logger.warning(f"familysql 查询 {name} 失败: {e}")
        return lines[:limit]

    def _archive_batch(self, trig, target):
        """合并整批触发消息为一条事实候选（status=raw），一次争论=一条待审，不逐条入库。"""
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return "not_configured"
        a_name = self.get_plugin_config("role_a_name", "") or "我"
        senders, lines = [], []
        for m in trig[:10]:
            if m["sender"] and m["sender"] not in senders:
                senders.append(m["sender"])
            lines.append(f"{m['sender'] or '对方'}：{m['text'][:80]}")
        body = {
            "timestamp": datetime.now().isoformat(),
            "people": ",".join(dict.fromkeys(senders + [a_name])),
            "tags": f"微信,{target}",
            "content": f"[{target}] " + " | ".join(lines),
            "status": "raw",
        }
        try:
            resp = self._session.post(
                f"{url}/api/events", json=body, headers=self._fs_headers(), timeout=10,
            )
            if resp.status_code == 201:
                self.logger.info(
                    f"已投递 familysql 事实候选（合并{len(trig)}条） id={resp.json().get('id')}")
                return "ok"
            return f"fail: HTTP {resp.status_code}"
        except Exception as e:
            self.logger.warning(f"familysql 投递失败: {e}")
            return f"fail: {e}"

    def archive_to_familysql(self, sender: str, target: str, content: str, create_time) -> str:
        """投递事实候选：status=raw，severity_self 不填（由人填），valence 留给 familysql 的 AI 建议。"""
        url = self.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return "not_configured"
        a_name = self.get_plugin_config("role_a_name", "") or "我"
        people = a_name if not sender or sender == a_name else f"{sender},{a_name}"
        body = {
            "timestamp": datetime.fromtimestamp(create_time).isoformat() if create_time else datetime.now().isoformat(),
            "people": people,
            "tags": f"微信,{target}",
            "content": f"[{target}] {sender}：{content[:300]}",
            "status": "raw",
        }
        try:
            resp = self._session.post(
                f"{url}/api/events", json=body, headers=self._fs_headers(), timeout=10,
            )
            if resp.status_code == 201:
                self.logger.info(f"已投递 familysql 事实候选 id={resp.json().get('id')}")
                return "ok"
            return f"fail: HTTP {resp.status_code}"
        except Exception as e:
            self.logger.warning(f"familysql 投递失败: {e}")
            return f"fail: {e}"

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
