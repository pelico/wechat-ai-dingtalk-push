"""
钉钉推送插件的轻量管理台（aiohttp，独立线程运行）。

功能：
- 消息流：插件实际收到/跳过/投递分析的每条消息及原因
- 配置编辑：过滤规则、分析触发、familysql 集成，保存即热重载并持久化到 config.yaml
- 连通测试：familysql 连接测试
- 说明：AI 分析与钉钉推送出口统一在 familysql（live_reply + 通知出口），本插件是纯桥

鉴权：Bearer token，复用 WECHAT_AI_UI_TOKEN 或 WECHAT_AI_MCP_TOKEN。
"""

import asyncio
import logging
import os
import threading
import time
from urllib.parse import quote_plus

from aiohttp import web

PLUGIN_CONFIG_KEY = "plugins.dingtalk-push-plugin"


class PluginWebUI:
    def __init__(self, plugin, port: int):
        self.plugin = plugin
        self.port = port
        self.started_at = time.time()
        self.logger = logging.getLogger("dingtalk-push-ui")

    # ---------- 生命周期 ----------

    def start(self):
        threading.Thread(target=self._run, daemon=True, name="dingtalk-push-ui").start()

    def _run(self):
        try:
            asyncio.run(self._serve())
        except Exception as e:
            self.logger.error(f"管理台启动失败: {e}")

    async def _serve(self):
        app = web.Application()
        app.router.add_get("/", self._index)
        app.router.add_get("/api/status", self._status)
        app.router.add_get("/api/messages", self._messages)
        app.router.add_get("/api/chats", self._chats)
        app.router.add_get("/api/config", self._get_config)
        app.router.add_post("/api/config", self._set_config)
        app.router.add_get("/api/chat-contexts", self._chat_contexts)
        app.router.add_post("/api/chat-context", self._chat_context_save)
        app.router.add_post("/api/test-familysql", self._test_familysql)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", self.port)
        await site.start()
        self.logger.info(f"管理台已启动: http://0.0.0.0:{self.port}")
        while True:
            await asyncio.sleep(3600)

    # ---------- 鉴权 ----------

    def _authorized(self, request) -> bool:
        token = os.environ.get("WECHAT_AI_UI_TOKEN") or os.environ.get("WECHAT_AI_MCP_TOKEN") or ""
        if not token:
            return False
        auth = request.headers.get("Authorization", "")
        return auth == f"Bearer {token}"

    def _guard(self, request):
        if not self._authorized(request):
            return web.json_response({"error": "未授权"}, status=401)
        return None

    # ---------- API ----------

    async def _index(self, request):
        return web.Response(text=INDEX_HTML, content_type="text/html", charset="utf-8")

    async def _status(self, request):
        if err := self._guard(request):
            return err
        cfg = self.plugin.get_validated_plugin_config()
        h = self.plugin.history
        return web.json_response({
            "uptime_seconds": int(time.time() - self.started_at),
            "fs_configured": bool(cfg.familysql_url),
            "total_seen": self.plugin.stats["seen"],
            "total_pushed": self.plugin.stats["pushed"],
            "total_skipped": self.plugin.stats["skipped"],
            "total_failed": self.plugin.stats["failed"],
            "history_size": len(h),
        })

    async def _messages(self, request):
        if err := self._guard(request):
            return err
        limit = int(request.query.get("limit", 200))
        items = list(self.plugin.history)[-limit:]
        items.reverse()  # 最新在前
        return web.json_response({"messages": items})

    async def _chats(self, request):
        if err := self._guard(request):
            return err
        # 从消息流水聚合出会话列表（ID/名称/条数/最近时间），供白名单一键填入
        chats = {}
        for rec in self.plugin.history:
            cid = rec.get("chat_id") or rec.get("target") or ""
            if not cid:
                continue
            c = chats.setdefault(cid, {"chat_id": cid, "name": rec.get("target") or "",
                                       "count": 0, "last_time": ""})
            c["count"] += 1
            if rec.get("time"):
                c["last_time"] = rec["time"]
        items = sorted(chats.values(), key=lambda x: x["last_time"], reverse=True)
        return web.json_response({"chats": items})

    async def _get_config(self, request):
        if err := self._guard(request):
            return err
        return web.json_response(self.plugin.get_validated_plugin_config().model_dump())

    async def _set_config(self, request):
        if err := self._guard(request):
            return err
        try:
            body = await request.json()
            for list_field in ("skip_types", "chat_allowlist", "multi_roles", "trivial_extra", "archive_allowlist"):
                value = body.get(list_field)
                if isinstance(value, str):
                    body[list_field] = [s.strip() for s in value.split(",") if s.strip()]
            validated = type(self.plugin.get_validated_plugin_config())(**body)
        except Exception as e:
            return web.json_response({"error": f"配置校验失败: {e}"}, status=400)
        try:
            # 上游 Config.set：原子写回 config.yaml（ruamel round-trip 保留注释）+ 内存更新
            self.plugin.bot.config.set(PLUGIN_CONFIG_KEY, validated.model_dump())
            self.plugin.reload_plugin_config()
        except Exception as e:
            return web.json_response({"error": f"保存失败: {e}"}, status=500)
        self.logger.info("配置已通过管理台更新并热重载")
        return web.json_response({"ok": True, "config": validated.model_dump()})

    async def _chat_contexts(self, request):
        if err := self._guard(request):
            return err
        # 代理 familysql 的对话背景列表（供会话列表标注"已配背景"）
        url = self.plugin.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return web.json_response({"contexts": []})
        try:
            resp = self.plugin._session.get(
                f"{url}/api/chat-contexts", headers=self.plugin._fs_headers(), timeout=10)
            if resp.status_code == 200:
                return web.json_response({"contexts": resp.json() or []})
            return web.json_response({"error": f"HTTP {resp.status_code}"}, status=502)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=502)

    async def _chat_context_save(self, request):
        if err := self._guard(request):
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad json"}, status=400)
        chat_key = str(body.get("chat_key") or "").strip()
        if not chat_key:
            return web.json_response({"error": "chat_key 不能为空"}, status=400)
        url = self.plugin.get_plugin_config("familysql_url", "").strip().rstrip("/")
        if not url:
            return web.json_response({"error": "familysql 未配置"}, status=400)
        payload = {"chat_key": chat_key,
                   "chat_name": str(body.get("chat_name") or ""),
                   "background": str(body.get("background") or "")}
        try:
            if body.get("delete"):
                resp = self.plugin._session.delete(
                    f"{url}/api/chat-contexts/{quote_plus(chat_key)}",
                    headers=self.plugin._fs_headers(), timeout=10)
            else:
                resp = self.plugin._session.post(
                    f"{url}/api/chat-contexts", json=payload,
                    headers=self.plugin._fs_headers(), timeout=10)
            if resp.status_code in (200, 201):
                return web.json_response({"ok": True})
            return web.json_response({"error": f"HTTP {resp.status_code}"}, status=502)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=502)

    async def _test_familysql(self, request):
        if err := self._guard(request):
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        url = str(body.get("familysql_url") or "").strip()
        token = str(body.get("familysql_token") or "").strip()
        if not url:
            return web.json_response({"error": "未配置 URL"}, status=400)
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        try:
            resp = self.plugin._session.get(
                url.rstrip("/") + "/api/metadata", headers=headers, timeout=10)
            if resp.status_code == 200:
                data = resp.json()
                people = data.get("people") if isinstance(data, dict) else None
                n = len(people) if isinstance(people, list) else "?"
                return web.json_response({"result": f"ok（连接成功，人物数 {n}）"})
            return web.json_response({"result": f"HTTP {resp.status_code}（401 = token 不对）"})
        except Exception as e:
            return web.json_response({"result": f"连接失败: {e}"})


INDEX_HTML = r"""<!DOCTYPE html>
<html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>微信桥 · 管理台</title>
<style>
:root{--bg:#0f1115;--card:#1a1d24;--line:#2a2e38;--fg:#e6e8ec;--dim:#8b90a0;--ok:#4ade80;--warn:#fbbf24;--bad:#f87171;--acc:#6ea8fe}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--fg);font:14px/1.6 -apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:1280px;margin:24px auto;padding:0 16px}
h1{font-size:18px;margin-bottom:4px}
.sub{color:var(--dim);font-size:12px;margin-bottom:16px}
.chips{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px}
.chip{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:6px 12px;font-size:12px}
.chip b{font-weight:600}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;vertical-align:middle}
.tabs{display:flex;gap:4px;border-bottom:1px solid var(--line);margin-bottom:16px}
.tabs button{background:none;border:none;color:var(--dim);padding:8px 16px;cursor:pointer;font-size:14px;border-bottom:2px solid transparent}
.tabs button.on{color:var(--fg);border-color:var(--acc)}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px;margin-bottom:16px}
table{width:100%;border-collapse:collapse;font-size:13px}
th{color:var(--dim);text-align:left;font-weight:500;padding:6px 8px;border-bottom:1px solid var(--line);white-space:nowrap}
td{padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top;word-break:break-all}
.tag{font-size:11px;padding:1px 8px;border-radius:6px;white-space:nowrap}
.tag.pushed{background:#052e16;color:var(--ok)}.tag.analyzed{background:#052e16;color:var(--ok)}.tag.skipped{background:#292524;color:var(--dim)}.tag.failed{background:#450a0a;color:var(--bad)}.tag.self{background:#0c2a4d;color:var(--acc)}.tag.buffered{background:#312e81;color:#a5b4fc}.tag.trivial{background:#292524;color:var(--dim)}
label{display:block;color:var(--dim);font-size:12px;margin:10px 0 4px}
.card h3{font-size:14px;margin:0 0 6px;color:var(--acc)}
.card{scroll-margin-top:12px}
input[type=text],input[type=number],input[type=password]{width:100%;background:var(--bg);border:1px solid var(--line);border-radius:8px;color:var(--fg);padding:8px 10px;font-size:13px}
.row{display:flex;gap:12px}.row>div{flex:1}
button.act{background:var(--acc);color:#0b1020;border:none;border-radius:8px;padding:8px 18px;font-size:13px;cursor:pointer;font-weight:600}
button.ghost{background:none;border:1px solid var(--line);color:var(--fg);border-radius:8px;padding:8px 14px;cursor:pointer;font-size:13px}
.hint{color:var(--dim);font-size:12px;margin-top:6px}
#toast{position:fixed;bottom:24px;left:50%;transform:translateX(-50%);background:var(--card);border:1px solid var(--line);border-radius:8px;padding:10px 18px;display:none;font-size:13px}
.check{display:flex;align-items:center;gap:8px;margin-top:10px;color:var(--fg);font-size:13px}
.empty{color:var(--dim);text-align:center;padding:24px 0}
</style></head><body><div class="wrap">
<h1>微信桥 · 管理台</h1>
<div class="sub">只读旁路 · AI 建议只进钉钉，不回微信 · 配置保存后热重载</div>
<div class="chips" id="chips"></div>
<div class="tabs"><button class="on" data-t="msg">消息流</button><button data-t="cfg">设置</button></div>

<div id="tab-msg">
  <div class="card" style="display:flex;justify-content:space-between;align-items:center">
    <span class="hint" id="msg-count"></span>
    <label class="check" style="margin:0"><input type="checkbox" id="auto" checked> 自动刷新(3s)</label>
  </div>
  <div class="card"><table><thead><tr><th style="width:130px">时间</th><th style="width:160px">会话</th><th style="width:70px">类型</th><th>内容</th><th style="width:80px">状态</th></tr></thead>
  <tbody id="msgs"><tr><td colspan="5" class="empty">加载中…</td></tr></tbody></table></div>
</div>

<div id="tab-cfg" style="display:none">
  <div class="card">
    <h3>🔍 推送过滤（什么消息值得看）</h3>
    <div class="row">
      <div><label>最短消息长度（低于此长度不推送）</label><input type="number" id="min_text_length"></div>
      <div><label>跳过的消息类型（逗号分隔中文名）</label><input type="text" id="skip_types"></div>
    </div>
    <label class="check"><input type="checkbox" id="include_chatrooms"> 推送群聊消息</label>
    <label>会话白名单（群ID/对话ID/显示名，逗号分隔；留空=不过滤。从下面列表点选自动填入）</label>
    <input type="text" id="chat_allowlist">
    <div id="chat-list" class="hint" style="margin-top:6px;display:flex;flex-wrap:wrap;gap:6px"></div>
  </div>

  <div class="card">
    <h3>🔇 智能降噪（聚合推送）</h3>
    <div class="row">
      <div><label>聚合模式</label><select id="aggregation_mode" style="width:100%;background:var(--bg);border:1px solid var(--line);border-radius:8px;color:var(--fg);padding:8px 10px;font-size:13px"><option value="smart">智能聚合（推荐）</option><option value="fixed">固定静默窗</option><option value="off">关闭（每条立即分析）</option></select></div>
      <div><label>静默等待（秒，smart/fixed 通用）</label><input type="number" id="aggregation_min_wait"></div>
      <div><label>硬顶观察（秒，smart 专用）</label><input type="number" id="aggregation_max_wait"></div>
    </div>
    <label class="check"><input type="checkbox" id="skip_trivial"> 闲聊跳过（问候/语气词/纯表情只记上下文，不分析不推送）</label>
    <label>额外闲聊正则（逗号分隔，对整条消息匹配）</label>
    <input type="text" id="trivial_extra">
    <div class="hint" style="margin-top:8px">智能聚合：安静时几秒内整批分析；对方连珠炮时延长观察至硬顶后一次分析完，避免争论被强行断句。分级推送由 familysql 完成（【无需回应】只推一行轻通知）。</div>
  </div>

  <div class="card">
    <h3>🎭 分析触发（谁发言时触发 AI 分析）</h3>
    <div class="row">
      <div><label>A 昵称（我方；A 用小号发言可留空自动识别）</label><input type="text" id="role_a_name"></div>
      <div><label>B 昵称（对方；设置后仅 B 发言触发分析）</label><input type="text" id="role_b_name"></div>
    </div>
    <label>多方名册（逗号分隔，如：妻子, 孩子。名册成员发言触发分析，输出逐人心态+自省；与 B 二选一）</label>
    <input type="text" id="multi_roles">
    <div class="hint" style="margin-top:8px">三人以上会话用名册，双人对话填 B 即可；两者都不填 = 所有过滤后的消息都触发。</div>
  </div>

  <div class="card">
    <h3>🧠 分析中枢（familysql）</h3>
    <div class="hint" style="margin:0 0 8px">AI 分析统一由 familysql 完成：提示词在 familysql 的 mode_prompts 里编辑 live_reply，LLM 走它的 llm_profiles。未配置 URL 时只推原文。</div>
    <div class="row">
      <div><label>URL（留空=关闭分析，例 http://host.docker.internal:18080）</label><input type="text" id="familysql_url" placeholder="http://host.docker.internal:18080"></div>
      <div><label>APP_TOKEN（familysql 未设鉴权可留空）</label><input type="password" id="familysql_token"></div>
    </div>
    <div class="row">
      <div><label class="check" style="margin-top:20px"><input type="checkbox" id="familysql_auto_archive"> 自动投递事实候选（status=raw，待审核）</label></div>
    </div>
    <div class="row">
      <div><label>入库白名单（只把这些会话投进事实库；留空=跟随推送白名单。防非家庭对话污染事实库）</label><input type="text" id="archive_allowlist"></div>
      <div><label>归档阈值（段落总消息数含我的回复，少于 N 条不入库）</label><input type="number" id="archive_min_messages"></div>
    </div>
    <div class="row">
      <div><label>归档段静默结算（秒）：双方停顿超过该时长即结算一段（互聊中不切分）</label><input type="number" id="archive_silence"></div>
      <div><label>归档段硬顶（秒）：单段最长观察时长，防极端长聊无限拉长</label><input type="number" id="archive_max_length"></div>
    </div>
    <button class="ghost" id="btn-test-fs" onclick="testFS()">测试 familysql 连接</button> <span id="fs-result" class="hint"></span>
  </div>

  <div class="card" style="position:sticky;bottom:0;z-index:5;box-shadow:0 -4px 16px rgba(0,0,0,.4)">
    <div style="display:flex;gap:10px;align-items:center">
      <button class="act" onclick="saveCfg()">保存（热重载）</button>
      <span class="hint" id="test-result" style="margin:0"></span>
    </div>
    <div class="hint" style="margin-top:8px">钉钉推送由 familysql 统一出口（webhook 配在 familysql 的 compose 环境变量里）；保存即时生效，微信进程不受影响；修改 ui_port 需重启容器。</div>
  </div>
</div>
<div id="ctx-dialog" style="display:none;position:fixed;inset:0;background:rgba(0,0,0,.6);z-index:50;align-items:center;justify-content:center">
  <div class="card" style="width:640px;max-width:92vw">
    <h3>🧩 对话专属背景：<span id="ctx-name"></span></h3>
    <div class="hint" style="margin:6px 0">分析这段对话时会叠加此背景给 AI（通用 live_reply 提示词不变）。例如与 C 聊天写"他是我的直属领导，最近在评估我的晋升"，与 D 写"她是我大学室友，说话直但没恶意"。留空/删除则走通用兜底。chat_key：<span id="ctx-key" style="color:var(--acc)"></span></div>
    <textarea id="ctx-bg" rows="6" style="width:100%;background:var(--bg);border:1px solid var(--line);border-radius:8px;color:var(--fg);padding:8px 10px;font-size:13px"></textarea>
    <div style="margin-top:10px;display:flex;gap:10px">
      <button class="act" onclick="saveCtx()">保存</button>
      <button class="ghost" onclick="delCtx()">删除背景</button>
      <button class="ghost" onclick="closeCtx()">取消</button>
    </div>
  </div>
</div>
<div id="toast"></div>
<script>
const S={tab:'msg',timer:null};
const $=s=>document.querySelector(s);
function toast(m,ok=true){const t=$('#toast');t.textContent=m;t.style.borderColor=ok?'var(--line)':'var(--bad)';t.style.display='block';setTimeout(()=>t.style.display='none',2500)}
function auth(){let t=localStorage.getItem('ui_token');if(!t){t=prompt('请输入管理台 Token（.env 里 WECHAT_AI_MCP_TOKEN）');if(t)localStorage.setItem('ui_token',t)}return t}
function api(path,opt={}){return fetch(path,{...opt,headers:{'Content-Type':'application/json','Authorization':'Bearer '+localStorage.getItem('ui_token')}}).then(r=>{if(r.status==401){localStorage.removeItem('ui_token');auth();throw new Error('未授权')}return r.json()})}
function dot(b){return `<span class="dot" style="background:${b?'var(--ok)':'var(--dim)'}"></span>`}
async function loadStatus(){try{const s=await api('/api/status');
$('#chips').innerHTML=`<div class="chip">运行 ${Math.floor(s.uptime_seconds/60)} 分钟</div>
<div class="chip">${dot(s.fs_configured)}分析中枢 <b>${s.fs_configured?'familysql 已连接':'未配置(仅记录不分析)'}</b></div>
<div class="chip">收到 <b>${s.total_seen}</b> · 分析 <b>${s.total_pushed}</b> · 跳过 <b>${s.total_skipped}</b> · 失败 <b>${s.total_failed}</b></div>`}catch(e){}}
async function loadMsgs(){try{const d=await api('/api/messages?limit=200');const m=d.messages||[];
$('#msg-count').textContent=`共 ${m.length} 条（内存保留最近 500 条）`;
$('#msgs').innerHTML=m.length?m.map(x=>`<tr><td>${x.time||''}</td><td>${esc((x.target||'')+(x.role==='self'?' (我发出)':(x.sender&&x.sender!==x.target?' ← '+x.sender:'')))}</td><td>${x.type||''}</td><td>${esc((x.content||'').slice(0,120))}</td><td><span class="tag ${x.action}">${x.action==='pushed'||x.action==='analyzed'?'已分析':x.action==='buffered'?'聚合中':x.action==='trivial'?'闲聊':x.action==='failed'?'失败':x.action==='self'?'自己发送':'跳过'}</span>${x.detail?`<div class="hint">${esc(x.detail)}</div>`:''}</td></tr>`).join(''):'<tr><td colspan="5" class="empty">暂无消息</td></tr>'}catch(e){}}
function esc(s){return (s||'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
async function loadCfg(){try{const c=await api('/api/config');
$('#min_text_length').value=c.min_text_length??2;$('#skip_types').value=(c.skip_types||[]).join(', ');
$('#include_chatrooms').checked=!!c.include_chatrooms;
$('#role_a_name').value=c.role_a_name||'';$('#role_b_name').value=c.role_b_name||'';
$('#multi_roles').value=(c.multi_roles||[]).join(', ');
$('#familysql_url').value=c.familysql_url||'';$('#familysql_token').value=c.familysql_token||'';
$('#familysql_auto_archive').checked=!!c.familysql_auto_archive;
$('#chat_allowlist').value=(c.chat_allowlist||[]).join(', ');
$('#aggregation_mode').value=c.aggregation_mode||'smart';
$('#aggregation_min_wait').value=c.aggregation_min_wait==null?8:c.aggregation_min_wait;
$('#aggregation_max_wait').value=c.aggregation_max_wait==null?90:c.aggregation_max_wait;
$('#skip_trivial').checked=c.skip_trivial==null?true:!!c.skip_trivial;
$('#trivial_extra').value=(c.trivial_extra||[]).join(', ');
$('#archive_allowlist').value=(c.archive_allowlist||[]).join(', ');
$('#archive_min_messages').value=c.archive_min_messages==null?2:c.archive_min_messages;
$('#archive_silence').value=c.archive_silence==null?60:c.archive_silence;
$('#archive_max_length').value=c.archive_max_length==null?600:c.archive_max_length;
api('/api/chats').then(d=>{const el=$('#chat-list');
el.innerHTML=(d.chats||[]).map(c=>`<span style="display:inline-flex;align-items:center;gap:4px;border:1px solid var(--line);border-radius:8px;padding:3px 8px">
<button class="ghost" style="padding:2px 6px;font-size:12px;border:none" onclick="addAllow('${esc(c.chat_id)}')" title="加入白名单：${esc(c.chat_id)}">${esc(c.name)} (${c.count})</button>
<button class="ghost" style="padding:2px 6px;font-size:12px" id="ctxbtn-${btoa(unescape(encodeURIComponent(c.chat_id))).replace(/=/g,'')}" onclick="openCtx('${esc(c.chat_id)}','${esc(c.name)}')">背景</button></span>`).join('')||'暂无会话记录（收到消息后出现）';
return api('/api/chat-contexts')}).then(d=>loadCtxMarks((d&&d.contexts)||[])).catch(()=>{})}catch(e){}}
async function loadCtxMarks(ctxs){try{const list=ctxs&&ctxs.length?ctxs:((await api('/api/chat-contexts')).contexts||[]);
document.querySelectorAll('[id^="ctxbtn-"]').forEach(b=>{b.textContent='背景'});
list.forEach(x=>{const id='ctxbtn-'+btoa(unescape(encodeURIComponent(x.chat_key))).replace(/=/g,'');const b=document.getElementById(id);if(b)b.textContent='背景●'})}catch(e){}}
function openCtx(key,name){$('#ctx-key').value=key;$('#ctx-name').textContent=name;
api('/api/chat-contexts').then(d=>{const hit=(d.contexts||[]).find(x=>x.chat_key===key);$('#ctx-bg').value=hit?(hit.background||''):'';$('#ctx-dialog').style.display='flex'}).catch(()=>{$('#ctx-bg').value='';$('#ctx-dialog').style.display='flex'})}
function closeCtx(){$('#ctx-dialog').style.display='none'}
async function saveCtx(){const body={chat_key:$('#ctx-key').value,chat_name:$('#ctx-name').textContent,background:$('#ctx-bg').value};
try{await api('/api/chat-context',{method:'POST',body:JSON.stringify(body)});toast('背景已保存（下次分析即生效）');closeCtx();loadCtxMarks()}catch(e){toast(e.message,false)}}
async function delCtx(){if(!confirm('删除该对话的专属背景？'))return;
try{await api('/api/chat-context',{method:'POST',body:JSON.stringify({chat_key:$('#ctx-key').value,delete:true})});toast('已删除');closeCtx();loadCtxMarks()}catch(e){toast(e.message,false)}}
function addAllow(id){const el=$('#chat_allowlist');const cur=new Set(el.value.split(',').map(s=>s.trim()).filter(Boolean));
cur.add(id);el.value=[...cur].join(', ')}
async function testFS(){const r=$('#fs-result');r.textContent='测试中…';
try{const cfg={};['familysql_url','familysql_token'].forEach(k=>cfg[k]=$('#'+k).value.trim());
const resp=await api('/api/test-familysql',{method:'POST',body:JSON.stringify(cfg)});r.textContent=resp.result||resp.error||JSON.stringify(resp)}catch(e){r.textContent='失败: '+e}}
async function saveCfg(){const body={
min_text_length:+$('#min_text_length').value||2,skip_types:$('#skip_types').value,include_chatrooms:$('#include_chatrooms').checked,
role_a_name:$('#role_a_name').value.trim(),role_b_name:$('#role_b_name').value.trim(),
multi_roles:$('#multi_roles').value,chat_allowlist:$('#chat_allowlist').value,
aggregation_mode:$('#aggregation_mode').value,aggregation_min_wait:+$('#aggregation_min_wait').value||8,
aggregation_max_wait:+$('#aggregation_max_wait').value||90,skip_trivial:$('#skip_trivial').checked,
trivial_extra:$('#trivial_extra').value,archive_allowlist:$('#archive_allowlist').value,
archive_min_messages:+$('#archive_min_messages').value||2,
archive_silence:+$('#archive_silence').value||60,archive_max_length:+$('#archive_max_length').value||600,
familysql_url:$('#familysql_url').value.trim(),familysql_token:$('#familysql_token').value.trim(),
familysql_auto_archive:$('#familysql_auto_archive').checked};
try{await api('/api/config',{method:'POST',body:JSON.stringify(body)});toast('已保存并热重载');loadStatus()}catch(e){toast(e.message,false)}}
document.querySelectorAll('.tabs button').forEach(b=>b.onclick=()=>{document.querySelectorAll('.tabs button').forEach(x=>x.classList.remove('on'));b.classList.add('on');
S.tab=b.dataset.t;$('#tab-msg').style.display=S.tab==='msg'?'':'none';$('#tab-cfg').style.display=S.tab==='cfg'?'':'none';
if(S.tab==='cfg')loadCfg()});
function loop(){loadStatus();if(S.tab==='msg')loadMsgs()}
auth();loop();S.timer=setInterval(()=>{if($('#auto').checked)loop()},3000);
</script></div></body></html>"""
