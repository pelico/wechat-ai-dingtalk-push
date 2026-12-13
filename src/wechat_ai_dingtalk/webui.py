"""
纯桥插件的管理台（aiohttp，独立线程运行）。

功能：
- 消息流：每条消息的投递状态（待投递/已投递/落盘队列/跳过原因）
- 配置编辑：会话白名单、familysql 资料池投递参数，保存即热重载并持久化到 config.yaml
- 连通测试：familysql 连接测试
- 说明：分段、归纳、分析、推送全部在 familysql 侧；本桥只做搬运，唯一智能是重试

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
        app.router.add_post("/api/test-familysql", self._test_familysql)
        app.router.add_post("/api/flush-now", self._flush_now)
        app.router.add_get("/api/dbmap", self._dbmap)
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
        s = self.plugin.stats
        return web.json_response({
            "uptime_seconds": int(time.time() - self.started_at),
            "fs_configured": bool(cfg.familysql_url),
            "total_seen": s["seen"],
            "total_delivered": s["delivered"],
            "total_duplicated": s["duplicated"],
            "total_skipped": s["skipped"],
            "total_failed": s["failed"],
            "queue_watermark": s["queued"],
            "queue_dropped": s["dropped"],
            "buffer_size": len(self.plugin._buf),
            "history_size": len(h),
        })

    async def _messages(self, request):
        if err := self._guard(request):
            return err
        limit = int(request.query.get("limit", 200))
        items = list(self.plugin.history)[-limit:]
        items.reverse()  # 最新在前
        return web.json_response({"messages": items})

    async def _dbmap(self, request):
        """调试：框架数据库服务维护的消息表→会话用户名映射（排查 self 消息会话归属用）"""
        if err := self._guard(request):
            return err
        svc = getattr(getattr(self.plugin, "bot", None), "database_service", None)
        if not svc:
            return web.json_response({"error": "database_service 不可用"}, status=503)
        with svc._lock:
            tables = {t: u for (p, t), u in getattr(svc, "_table_username_map", {}).items()}
            paths = sorted({str(p) for (p, t) in getattr(svc, "_table_username_map", {})})
        return web.json_response({"tables": tables, "db_paths": paths})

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
        cfg = self.plugin.get_validated_plugin_config()
        out = cfg.model_dump()
        # token 不下发浏览器：管理台已按需放开到局域网，明文回显没必要。
        # 只回「是否已设置」，保存时空串 = 不修改（与 win 侧同口径）。
        out["familysql_token"] = ""
        out["token_set"] = bool((cfg.familysql_token or "").strip())
        return web.json_response(out)

    async def _set_config(self, request):
        if err := self._guard(request):
            return err
        try:
            body = await request.json()
            # 先合并当前配置再校验：前端只提交部分字段，直接 type(**body) 会把
            # 没提交的字段（priority / enabled / ui_port）重置成默认值。
            current = self.plugin.get_validated_plugin_config().model_dump()
            merged = {**current, **{k: v for k, v in body.items() if k in current}}
            # token 语义：空串 = 前端没改（GET 已打码）；explicit 标记或单个空格 = 清除。
            # 前端表单会 trim，所以「填空格清除」靠不住，这里以 familysql_token_clear 为准。
            if body.get("familysql_token_clear"):
                merged["familysql_token"] = ""
            else:
                tok = body.get("familysql_token")
                if isinstance(tok, str):
                    if tok == " " or tok.strip() == "":
                        merged["familysql_token"] = current["familysql_token"]
            for list_field in ("chat_allowlist",):
                value = merged.get(list_field)
                if isinstance(value, str):
                    merged[list_field] = [s.strip() for s in value.split(",") if s.strip()]
            validated = type(self.plugin.get_validated_plugin_config())(**merged)
        except Exception as e:
            return web.json_response({"error": f"配置校验失败: {e}"}, status=400)
        try:
            # 上游 Config.set：原子写回 config.yaml（ruamel round-trip 保留注释）+ 内存更新
            self.plugin.bot.config.set(PLUGIN_CONFIG_KEY, validated.model_dump())
            self.plugin.reload_plugin_config()
        except Exception as e:
            return web.json_response({"error": f"保存失败: {e}"}, status=500)
        self.logger.info("配置已通过管理台更新并热重载")
        out = validated.model_dump()
        out["familysql_token"] = ""
        out["token_set"] = bool((validated.familysql_token or "").strip())
        return web.json_response({"ok": True, "config": out})

    async def _flush_now(self, request):
        if err := self._guard(request):
            return err
        # 阻塞投递放线程池，避免卡 aiohttp 事件循环
        result = await asyncio.to_thread(self.plugin.flush_now_sync)
        return web.json_response(result)

    async def _test_familysql(self, request):
        if err := self._guard(request):
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        url = str(body.get("familysql_url") or "").strip()
        token = str(body.get("familysql_token") or "").strip()
        # 表单里的 token 是打码后的空串（GET /api/config 不回显），这里回退到已保存值，
        # 否则「测试连接」永远拿空 token 去连 → 误报 401
        if not token or not url:
            saved = self.plugin.get_validated_plugin_config()
            if not token:
                token = (saved.familysql_token or "").strip()
            if not url:
                url = (saved.familysql_url or "").strip()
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
.tag.delivered{background:#052e16;color:var(--ok)}.tag.queued{background:#312e81;color:#a5b4fc}.tag.skipped{background:#292524;color:var(--dim)}.tag.failed{background:#450a0a;color:var(--bad)}.tag.self{background:#0c2a4d;color:var(--acc)}
label{display:block;color:var(--dim);font-size:12px;margin:10px 0 4px}
.card h3{font-size:14px;margin:0 0 6px;color:var(--acc)}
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
<div class="sub">纯桥只读 · 消息原样投递 familysql 资料池 · 分段/归纳/推送都在 familysql · 配置保存后热重载</div>
<div class="chips" id="chips"></div>
<div class="tabs"><button class="on" data-t="msg">消息流</button><button data-t="cfg">设置</button></div>

<div id="tab-msg">
  <div class="card" style="display:flex;justify-content:space-between;align-items:center">
    <span class="hint" id="msg-count"></span>
    <label class="check" style="margin:0"><input type="checkbox" id="auto" checked> 自动刷新(3s)</label>
  </div>
  <div class="card"><table><thead><tr><th style="width:130px">时间</th><th style="width:160px">会话</th><th style="width:70px">类型</th><th>内容</th><th style="width:90px">状态</th></tr></thead>
  <tbody id="msgs"><tr><td colspan="5" class="empty">加载中…</td></tr></tbody></table></div>
</div>

<div id="tab-cfg" style="display:none">
  <div class="card">
    <h3>📡 会话白名单（隐私边界：决定什么能出微信这一侧）</h3>
    <label>会话白名单（群ID/对话ID/显示名，逗号分隔；留空=不过滤。从下面列表点选自动填入）</label>
    <input type="text" id="chat_allowlist">
    <div id="chat-list" class="hint" style="margin-top:6px;display:flex;flex-wrap:wrap;gap:6px"></div>
    <div class="hint" style="margin-top:8px">白名单是唯一的过滤：命中会话的全部消息（含单字、语音占位、我方回复）都进资料池，不做内容筛选。</div>
  </div>

  <div class="card">
    <h3>📦 资料池投递（familysql）</h3>
    <div class="hint" style="margin:0 0 8px">桥只回答"发了什么"。分段、归纳、事实入库、AI 分析与钉钉推送全部由 familysql 完成。</div>
    <div class="row">
      <div><label>URL（留空=只记录不投递，例 http://host.docker.internal:18080）</label><input type="text" id="familysql_url" placeholder="http://host.docker.internal:18080"></div>
      <div><label>APP_TOKEN（familysql 未设鉴权可留空）</label><input type="password" id="familysql_token">
        <button class="ghost" style="margin-top:6px" onclick="clearToken()">清除已保存的 Token</button></div>
    </div>
    <div class="row">
      <div><label>批量大小（缓冲满 N 条即投递）</label><input type="number" id="inbox_batch_size"></div>
      <div><label>最长等待（秒；不足一批时最多延迟 N 秒入池）</label><input type="number" id="inbox_flush_interval"></div>
    </div>
    <div class="row">
      <div><label>磁盘队列路径（投递失败落盘重试；/config 卷持久化）</label><input type="text" id="inbox_queue_path"></div>
      <div><label>磁盘队列容量上限（条，超出丢最旧）</label><input type="number" id="inbox_queue_max"></div>
    </div>
    <button class="ghost" id="btn-test-fs" onclick="testFS()">测试 familysql 连接</button> <span id="fs-result" class="hint"></span>
  </div>

  <div class="card" style="position:sticky;bottom:0;z-index:5;box-shadow:0 -4px 16px rgba(0,0,0,.4)">
    <div style="display:flex;gap:10px;align-items:center">
      <button class="act" onclick="saveCfg()">保存（热重载）</button>
      <span class="hint" id="test-result" style="margin:0"></span>
    </div>
    <div class="hint" style="margin-top:8px">钉钉推送由 familysql 统一出口；保存即时生效，微信进程不受影响；修改 ui_port 需重启容器。</div>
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
const q=s.queue_watermark>0?`<div class="chip">⚠️ 待发队列 <b>${s.queue_watermark}</b> 条（失败落盘，会自动补投）</div>`:'';
const buf=s.buffer_size>0?`<div class="chip">📦 缓冲 <b>${s.buffer_size}</b> 条 <button class="ghost" style="padding:1px 8px;font-size:12px" onclick="flushNow()">立即投递</button></div>`:'';
$('#chips').innerHTML=`<div class="chip">运行 ${Math.floor(s.uptime_seconds/60)} 分钟</div>
<div class="chip">${dot(s.fs_configured)}资料池 <b>${s.fs_configured?'familysql 已配置':'未配置(仅记录不投递)'}</b></div>
<div class="chip">收到 <b>${s.total_seen}</b> · 入池 <b>${s.total_delivered}</b> · 重复 <b>${s.total_duplicated}</b> · 未投递 <b>${s.total_skipped}</b> · 失败 <b>${s.total_failed}</b>${s.queue_dropped?` · 落盘丢弃 <b>${s.queue_dropped}</b>`:''}</div>${q}${buf}`}catch(e){}}
async function flushNow(){try{const r=await api('/api/flush-now',{method:'POST'});
if(r.error){toast('投递失败，已落盘队列: '+r.error,false)}else{toast(r.flushed?`已投递 ${r.flushed} 条（入池 ${r.received}）`:'缓冲为空')}loadStatus()}catch(e){toast('请求失败: '+e.message,false)}}
async function loadMsgs(){try{const d=await api('/api/messages?limit=200');const m=d.messages||[];
$('#msg-count').textContent=`共 ${m.length} 条（内存保留最近 500 条）`;
$('#msgs').innerHTML=m.length?m.map(x=>`<tr><td>${x.time||''}</td><td>${esc((x.target||'')+(x.role==='self'?' (我发出)':(x.sender&&x.sender!==x.target?' ← '+x.sender:'')))}</td><td>${x.type||''}</td><td>${esc((x.content||'').slice(0,120))}</td><td><span class="tag ${x.action}">${x.action==='delivered'?'已入池':x.action==='queued'?'待投递':x.action==='failed'?'失败':x.action==='self'?'自己发送':'未投递'}</span>${x.detail?`<div class="hint">${esc(x.detail)}</div>`:''}</td></tr>`).join(''):'<tr><td colspan="5" class="empty">暂无消息</td></tr>'}catch(e){}}
function esc(s){return (s||'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
async function loadCfg(){try{const c=await api('/api/config');
$('#chat_allowlist').value=(c.chat_allowlist||[]).join(', ');
$('#familysql_url').value=c.familysql_url||'';$('#familysql_token').value=c.familysql_token||'';
$('#familysql_token').placeholder=c.token_set?'已设置（留空 = 不修改；要清除请点下面的按钮）':'未设置（留空 = 不修改）';
$('#inbox_batch_size').value=c.inbox_batch_size==null?20:c.inbox_batch_size;
$('#inbox_flush_interval').value=c.inbox_flush_interval==null?30:c.inbox_flush_interval;
$('#inbox_queue_path').value=c.inbox_queue_path||'/config/inbox_queue.jsonl';
$('#inbox_queue_max').value=c.inbox_queue_max==null?5000:c.inbox_queue_max;
api('/api/chats').then(d=>{const el=$('#chat-list');
el.innerHTML=(d.chats||[]).map(c=>`<span style="display:inline-flex;align-items:center;gap:4px;border:1px solid var(--line);border-radius:8px;padding:3px 8px">
<button class="ghost" style="padding:2px 6px;font-size:12px;border:none" onclick="addAllow('${esc(c.chat_id)}')" title="加入白名单：${esc(c.chat_id)}">${esc(c.name)} (${c.count})</button></span>`).join('')||'暂无会话记录（收到消息后出现）'}).catch(()=>{})}catch(e){}}
function addAllow(id){const el=$('#chat_allowlist');const cur=new Set(el.value.split(',').map(s=>s.trim()).filter(Boolean));
cur.add(id);el.value=[...cur].join(', ')}
async function testFS(){const r=$('#fs-result');r.textContent='测试中…';
try{const cfg={};['familysql_url','familysql_token'].forEach(k=>cfg[k]=$('#'+k).value.trim());
const resp=await api('/api/test-familysql',{method:'POST',body:JSON.stringify(cfg)});r.textContent=resp.result||resp.error||JSON.stringify(resp)}catch(e){r.textContent='失败: '+e}}
async function clearToken(){if(!confirm('确认清除已保存的 familysql Token？清除后需重新填写才能投递'))return;
try{await api('/api/config',{method:'POST',body:JSON.stringify({familysql_token_clear:true})});
toast('Token 已清除');loadCfg()}catch(e){toast(e.message,false)}}
async function saveCfg(){const body={
chat_allowlist:$('#chat_allowlist').value,
familysql_url:$('#familysql_url').value.trim(),familysql_token:$('#familysql_token').value.trim(),
inbox_batch_size:+$('#inbox_batch_size').value||20,inbox_flush_interval:+$('#inbox_flush_interval').value||30,
inbox_queue_path:$('#inbox_queue_path').value.trim(),inbox_queue_max:+$('#inbox_queue_max').value||5000};
try{await api('/api/config',{method:'POST',body:JSON.stringify(body)});toast('已保存并热重载');loadStatus()}catch(e){toast(e.message,false)}}
document.querySelectorAll('.tabs button').forEach(b=>b.onclick=()=>{document.querySelectorAll('.tabs button').forEach(x=>x.classList.remove('on'));b.classList.add('on');
S.tab=b.dataset.t;$('#tab-msg').style.display=S.tab==='msg'?'':'none';$('#tab-cfg').style.display=S.tab==='cfg'?'':'none';
if(S.tab==='cfg')loadCfg()});
function loop(){loadStatus();if(S.tab==='msg')loadMsgs()}
auth();loop();S.timer=setInterval(()=>{if($('#auto').checked)loop()},3000);
</script></div></body></html>"""
