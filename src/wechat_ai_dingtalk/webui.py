"""
钉钉推送插件的轻量管理台（aiohttp，独立线程运行）。

功能：
- 消息流：插件实际收到/跳过/推送的每条消息及原因
- 配置编辑：webhook、LLM、过滤规则，保存即热重载并持久化到 config.yaml
- 连通测试：钉钉测试推送 / LLM 测试分析

鉴权：Bearer token，复用 WECHAT_AI_UI_TOKEN 或 WECHAT_AI_MCP_TOKEN。
"""

import asyncio
import logging
import os
import threading
import time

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
        app.router.add_post("/api/test/push", self._test_push)
        app.router.add_post("/api/test/llm", self._test_llm)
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
            "webhook_configured": bool(cfg.webhook_url),
            "llm_configured": bool(cfg.llm_base_url and cfg.llm_model),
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
            for list_field in ("skip_types", "chat_allowlist", "multi_roles"):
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

    async def _test_push(self, request):
        if err := self._guard(request):
            return err
        result = self.plugin.push_message("管理台测试", "管理台测试", "文本", "这是一条来自管理台的测试消息", "")
        return web.json_response({"result": result})

    async def _test_llm(self, request):
        if err := self._guard(request):
            return err
        cfg = self.plugin.get_validated_plugin_config()
        if not (cfg.llm_base_url and cfg.llm_model):
            return web.json_response({"error": "LLM 未配置"}, status=400)
        loop = asyncio.get_event_loop()
        analysis = await loop.run_in_executor(
            None, self.plugin.llm_analyze, "老板说明天早上九点前要方案，现在十一点了",
            cfg.llm_base_url, cfg.llm_model,
        )
        return web.json_response({"result": analysis or "LLM 调用失败（看容器日志）"})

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
<title>微信 → 钉钉 推送管理台</title>
<style>
:root{--bg:#0f1115;--card:#1a1d24;--line:#2a2e38;--fg:#e6e8ec;--dim:#8b90a0;--ok:#4ade80;--warn:#fbbf24;--bad:#f87171;--acc:#6ea8fe}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--fg);font:14px/1.6 -apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:960px;margin:24px auto;padding:0 16px}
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
.tag.pushed{background:#052e16;color:var(--ok)}.tag.skipped{background:#292524;color:var(--dim)}.tag.failed{background:#450a0a;color:var(--bad)}.tag.self{background:#0c2a4d;color:var(--acc)}
label{display:block;color:var(--dim);font-size:12px;margin:10px 0 4px}
input[type=text],input[type=number],input[type=password]{width:100%;background:var(--bg);border:1px solid var(--line);border-radius:8px;color:var(--fg);padding:8px 10px;font-size:13px}
.row{display:flex;gap:12px}.row>div{flex:1}
button.act{background:var(--acc);color:#0b1020;border:none;border-radius:8px;padding:8px 18px;font-size:13px;cursor:pointer;font-weight:600}
button.ghost{background:none;border:1px solid var(--line);color:var(--fg);border-radius:8px;padding:8px 14px;cursor:pointer;font-size:13px}
.hint{color:var(--dim);font-size:12px;margin-top:6px}
#toast{position:fixed;bottom:24px;left:50%;transform:translateX(-50%);background:var(--card);border:1px solid var(--line);border-radius:8px;padding:10px 18px;display:none;font-size:13px}
.check{display:flex;align-items:center;gap:8px;margin-top:10px;color:var(--fg);font-size:13px}
.empty{color:var(--dim);text-align:center;padding:24px 0}
</style></head><body><div class="wrap">
<h1>微信 → 钉钉 推送管理台</h1>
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
    <div class="row"><div><label>钉钉 Webhook</label><input type="text" id="webhook_url" placeholder="https://oapi.dingtalk.com/robot/send?access_token=..."></div></div>
    <div class="row"><div><label>加签密钥 secret</label><input type="text" id="secret" placeholder="SEC 开头，安全设置选加签时填"></div>
    <div><label>LLM 超时(秒)</label><input type="number" id="llm_timeout"></div></div>
    <div class="row"><div><label>LLM Base URL（OpenAI 兼容，留空=只推原文）</label><input type="text" id="llm_base_url" placeholder="http://host.docker.internal:11434/v1"></div></div>
    <div class="row"><div><label>LLM API Key（Ollama 随便填非空）</label><input type="password" id="llm_api_key"></div>
    <div><label>LLM 模型</label><input type="text" id="llm_model" placeholder="qwen3:8b"></div></div>
    <div class="row"><div><label>最短消息长度（低于此长度不推送）</label><input type="number" id="min_text_length"></div></div>
    <label>会话白名单（群ID/对话ID/显示名，逗号分隔；留空=不过滤。从下面列表点选自动填入）</label>
    <input type="text" id="chat_allowlist">
    <div id="chat-list" class="hint" style="margin-top:6px;display:flex;flex-wrap:wrap;gap:6px"></div>
    <label>跳过的消息类型（逗号分隔中文名）</label><input type="text" id="skip_types">
    <label class="check"><input type="checkbox" id="include_chatrooms"> 推送群聊消息</label>
    <label class="check"><input type="checkbox" id="observer_mode"> 观察者模式（群聊分析对话，不生成给小号的回复建议）</label>
    <div class="row">
      <div><label>A 昵称（我方；A 用小号发言可留空自动识别）</label><input type="text" id="role_a_name"></div>
      <div><label>B 昵称（对方；设置后仅 B 发言触发分析）</label><input type="text" id="role_b_name"></div>
    </div>
    <div class="row">
      <div><label>多方名册（逗号分隔，如：妻子, 孩子。名册成员发言触发分析，输出逐人心态+自省；与 B 二选一）</label><input type="text" id="multi_roles"></div>
    </div>
    <label>自定义 Prompt 模板（占位符 {{context}} {{message}} {{role_a}} {{role_b}}；留空用内置逻辑）</label>
    <textarea id="prompt_template" rows="6" style="width:100%;background:var(--bg);border:1px solid var(--line);border-radius:8px;color:var(--fg);padding:8px 10px;font-size:13px;font-family:monospace"></textarea>
    <hr style="border:none;border-top:1px solid var(--line);margin:14px 0">
    <label>familysql 集成（长期事实库）</label>
    <div class="row">
      <div><label>URL（例 http://host.docker.internal:18080，留空=关闭）</label><input type="text" id="familysql_url" placeholder="http://host.docker.internal:18080"></div>
      <div><label>APP_TOKEN</label><input type="password" id="familysql_token"></div>
    </div>
    <div class="row">
      <div><label>LLM 分析注入历史事实条数（0=不注入）</label><input type="number" id="familysql_history_limit"></div>
      <div><label class="check" style="margin-top:20px"><input type="checkbox" id="familysql_auto_archive"> 自动投递事实候选（status=raw，待审核）</label></div>
    </div>
    <button class="ghost" id="btn-test-fs" onclick="testFS()">测试 familysql 连接</button> <span id="fs-result" class="hint"></span>
    <div style="margin-top:16px;display:flex;gap:10px">
      <button class="act" onclick="saveCfg()">保存（热重载）</button>
      <button class="ghost" onclick="testPush()">测试钉钉推送</button>
      <button class="ghost" onclick="testLLM()">测试 LLM</button>
    </div>
    <div class="hint" id="test-result"></div>
    <div class="hint">webhook 为空时插件只记日志不推送；LLM 留空只推原文。修改 ui_port 需重启容器。</div>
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
<div class="chip">${dot(s.webhook_configured)}钉钉 <b>${s.webhook_configured?'已配置':'未配置'}</b></div>
<div class="chip">${dot(s.llm_configured)}LLM <b>${s.llm_configured?'已配置':'未配置(只推原文)'}</b></div>
<div class="chip">收到 <b>${s.total_seen}</b> · 推送 <b>${s.total_pushed}</b> · 跳过 <b>${s.total_skipped}</b> · 失败 <b>${s.total_failed}</b></div>`}catch(e){}}
async function loadMsgs(){try{const d=await api('/api/messages?limit=200');const m=d.messages||[];
$('#msg-count').textContent=`共 ${m.length} 条（内存保留最近 500 条）`;
$('#msgs').innerHTML=m.length?m.map(x=>`<tr><td>${x.time||''}</td><td>${esc((x.target||'')+(x.role==='self'?' (我发出)':(x.sender&&x.sender!==x.target?' ← '+x.sender:'')))}</td><td>${x.type||''}</td><td>${esc((x.content||'').slice(0,120))}</td><td><span class="tag ${x.action}">${x.action==='pushed'?'已推送':x.action==='failed'?'失败':x.action==='self'?'自己发送':'跳过'}</span>${x.detail?`<div class="hint">${esc(x.detail)}</div>`:''}</td></tr>`).join(''):'<tr><td colspan="5" class="empty">暂无消息</td></tr>'}catch(e){}}
function esc(s){return (s||'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
async function loadCfg(){try{const c=await api('/api/config');
$('#webhook_url').value=c.webhook_url||'';$('#secret').value=c.secret||'';
$('#llm_base_url').value=c.llm_base_url||'';$('#llm_api_key').value=c.llm_api_key||'';$('#llm_model').value=c.llm_model||'';$('#llm_timeout').value=c.llm_timeout||60;
$('#min_text_length').value=c.min_text_length??2;$('#skip_types').value=(c.skip_types||[]).join(', ');
$('#include_chatrooms').checked=!!c.include_chatrooms;$('#observer_mode').checked=!!c.observer_mode;
$('#role_a_name').value=c.role_a_name||'';$('#role_b_name').value=c.role_b_name||'';$('#prompt_template').value=c.prompt_template||'';
$('#multi_roles').value=(c.multi_roles||[]).join(', ');
$('#familysql_url').value=c.familysql_url||'';$('#familysql_token').value=c.familysql_token||'';
$('#familysql_history_limit').value=c.familysql_history_limit==null?10:c.familysql_history_limit;
$('#familysql_auto_archive').checked=!!c.familysql_auto_archive;
$('#chat_allowlist').value=(c.chat_allowlist||[]).join(', ');
api('/api/chats').then(d=>{const el=$('#chat-list');
el.innerHTML=(d.chats||[]).map(c=>`<button class="ghost" style="padding:4px 10px;font-size:12px" onclick="addAllow('${esc(c.chat_id)}')" title="${esc(c.chat_id)}">${esc(c.name)} (${c.count})</button>`).join('')||'暂无会话记录（收到消息后出现）'}).catch(()=>{})}catch(e){}}
function addAllow(id){const el=$('#chat_allowlist');const cur=new Set(el.value.split(',').map(s=>s.trim()).filter(Boolean));
cur.add(id);el.value=[...cur].join(', ')}
async function testFS(){const r=$('#fs-result');r.textContent='测试中…';
try{const cfg={};['familysql_url','familysql_token'].forEach(k=>cfg[k]=$('#'+k).value.trim());
const resp=await api('/api/test-familysql',{method:'POST',body:JSON.stringify(cfg)});r.textContent=resp.result||resp.error||JSON.stringify(resp)}catch(e){r.textContent='失败: '+e}}
async function saveCfg(){const body={webhook_url:$('#webhook_url').value.trim(),secret:$('#secret').value.trim(),
llm_base_url:$('#llm_base_url').value.trim(),llm_api_key:$('#llm_api_key').value.trim(),llm_model:$('#llm_model').value.trim(),llm_timeout:+$('#llm_timeout').value||60,
min_text_length:+$('#min_text_length').value||2,skip_types:$('#skip_types').value,include_chatrooms:$('#include_chatrooms').checked,observer_mode:$('#observer_mode').checked,
role_a_name:$('#role_a_name').value.trim(),role_b_name:$('#role_b_name').value.trim(),prompt_template:$('#prompt_template').value,
multi_roles:$('#multi_roles').value,chat_allowlist:$('#chat_allowlist').value,
familysql_url:$('#familysql_url').value.trim(),familysql_token:$('#familysql_token').value.trim(),
familysql_auto_archive:$('#familysql_auto_archive').checked,familysql_history_limit:+$('#familysql_history_limit').value||0};
try{await api('/api/config',{method:'POST',body:JSON.stringify(body)});toast('已保存并热重载');loadStatus()}catch(e){toast(e.message,false)}}
async function testPush(){try{const r=await api('/api/test/push',{method:'POST'});$('#test-result').textContent='推送: '+r.result;toast(r.result==='ok'?'测试消息已发到钉钉':r.result,false)}catch(e){toast(e.message,false)}}
async function testLLM(){try{const r=await api('/api/test/llm',{method:'POST'});$('#test-result').textContent=r.error?('错误: '+r.error):('LLM 输出:\n'+r.result)}catch(e){toast(e.message,false)}}
document.querySelectorAll('.tabs button').forEach(b=>b.onclick=()=>{document.querySelectorAll('.tabs button').forEach(x=>x.classList.remove('on'));b.classList.add('on');
S.tab=b.dataset.t;$('#tab-msg').style.display=S.tab==='msg'?'':'none';$('#tab-cfg').style.display=S.tab==='cfg'?'':'none';
if(S.tab==='cfg')loadCfg()});
function loop(){loadStatus();if(S.tab==='msg')loadMsgs()}
auth();loop();S.timer=setInterval(()=>{if($('#auto').checked)loop()},3000);
</script></div></body></html>"""
