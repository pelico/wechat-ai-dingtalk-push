# 微信只读桥（wechat-bridge）

用 wechatauto-replica 的**纯 DB 只读路线**采集微信消息，本机浏览器面板展示。

| 模式 | 适用场景 | 启动 |
|---|---|---|
| **A · 一体化单进程**（默认推荐） | 采集器与面板同机，免 Docker | `python run_all.py` |
| **B · 分离模式**（可选） | 面板要跑在别的机器/容器 | 采集器 HTTP 推送 → Docker 桥 |

采集必须在宿主机执行：提取密钥需要读微信进程内存（`OpenProcess` + `ReadProcessMemory`），Linux 容器内做不到。Web 面板无此约束，同机即合并单进程。

## 只读红线（三层强制，不依赖自觉）

1. **加载隔离**：`importlib` 空包壳绕过 `wechatauto/__init__.py`（它会拉起 wx/guia/moment/media 全部模块），只加载 `logger.py` 与 `db.py`
2. **运行时拦截**：`sys.addaudithook` 审计钩子，pyautogui/uiautomation/cv2 等 UI 库及 wechatauto 写模块一 import 即抛错（不可移除，改错代码也会 fail-fast）
3. **启动自检**：建库后断言进程内仅存在 `wechatauto.{,logger,db,param}`，越界立即退出

另：只调用 `get_new_messages` / `get_sessions` / `get_nickname` 等只读方法；端口绑定 `127.0.0.1`；设置 `BRIDGE_TOKEN` 后除 `/api/health` 与静态页外全部接口要求 Bearer Token（消息属隐私，读接口不裸奔）；水位**成功入桥才提交**，失败回滚重推，`--dry-run` 不入库、不推进水位。

> **投递确认分两段（知悉）**：采集水位在「消息成功进入本机桥」时即提交，**并不等于已最终送达 familysql**。入桥后 familysql 投递若尚未完成就崩溃/关机，重启时桥只恢复窗口内（`MAX_MESSAGES`）仍标记为 `pending` 的消息；已滑出窗口的消息可能无法恢复，而采集水位又已推进，从而无法补采。是否触发取决于窗口大小、投递速度与停机时机。这条链路当前靠「familysql 落盘队列 + 每 20 秒重投」兜底，但跨重启的可靠恢复尚未覆盖「已滑出窗口」的情况，属已知限制。

## 运行

### 安装（最小依赖，勿直接装全量包）

```bash
python -m venv .venv-bridge
.venv-bridge/Scripts/python.exe -m pip install --no-deps wechatauto-replica==1.3.0.3
.venv-bridge/Scripts/python.exe -m pip install cryptography colorama zstandard requests pywin32
```

> 直接 `pip install wechatauto-replica` 会把 UIA/OCR 等发送能力依赖全部装进环境。`pywin32` 用于密钥缓存 DPAPI 加密（缺省退明文），`zstandard` 用于长文本解压。版本**钉死**——微信大版本升级后密钥偏移可能失效，升级前先 dry-run 验证。

### 模式 A：一体化（一条命令）

```bash
python run_all.py                    # 前台运行，Ctrl+C 停止
pythonw run_all.py                   # 无窗口后台
python run_all.py --once --dry-run   # 单次试跑：只打印，不入库、不推进水位（见下注）
python run_all.py --web-only --demo  # 无微信环境预览面板（虚构数据）
```

单进程 = uvicorn Web（`127.0.0.1:8765`）+ 只读采集循环，消息进程内直存，数据目录 `bridge/data/`。

> **`--dry-run` 并非完全无副作用**：它确实不入库（不 `ingest_messages`）、不推进采集水位（内存回滚、磁盘水位不动），但**仍会照常启动 Web 桥**，并可能写入 `bridge/data/sessions.json`（会话发现元数据）及初始化数据目录/配置。所以它更像「采集后走一遍本地面板链路，但不提交水位」，而非零副作用的纯试跑。

**单实例约束**：同机（同用户）只允许一个实例在跑，靠 `~/.wechat-bridge/bridge.lock` 文件锁实现。
第二个实例启动时直接退出（退出码 2）并打印占用者 PID / 端口 / 启动时间；进程被杀后锁由操作系统自动释放，**不会留下需要手动清的僵尸锁**。原因很实在：两个实例共用同一份 `state.json`（采集水位）和同一批微信快照，各自推进会互相覆盖，表现为「消息时有时无」并重复投递。演示/排障要并存时加 `--allow-multi`。

### 一键启动 / 停止（可选）

```bash
pythonw launcher.py          # 已在跑 → 弹窗提示「已在运行」，只开面板，不启第二个
pythonw stop_bridge.py       # 按端口找属主，结束整棵进程树（无窗运行没有黑窗可关）
pythonw launcher.py --autostart-on    # 开机自启（登录后静默启动，不开浏览器）
```

`launcher.py` 用 `pythonw` + `DETACHED_PROCESS` 起服务、日志落 `wechatauto_logs/bridge_<时间>.log`；
失败没有控制台可看，所以会弹窗并附日志尾部。

### 便携包（拷到别的机器，无需装 Python）

```bash
build_portable.bat           # 产物：dist\wechat-bridge-portable\（约 108MB）
```

产物内含官方 embeddable Python 3.11.9 + 最小依赖 + 代码，双击 `start.bat` 即起（无黑窗、自动开面板），`stop.bat` 停止，`run.bat` 是带日志窗口的前台模式。拷过去直接能跑，对方不需要装 Python、不需要联网。

- **依赖只下载一次**：首次构建后整套 python 环境会回写到 `vendor\pyenv-<版本>-amd64\`，之后重建命中缓存，全程离线（实测 32 分钟 → 6 秒）。想强制重装依赖就删掉该目录。
- **产物不带真实数据**：构建时清空 `bridge/data`，并在末尾自检——产物里出现 `messages.json` / `config.json` / 待投队列就 `exit 1`，避免把聊天记录和 familysql 凭据一起分发。
- **换机注意**：`state.json` 在用户目录（`~/.wechat-bridge/`），拷到新机器是空的，会按 `SEED_ON_FIRST_RUN` 从当前最新开始；同机若已有实例在跑，先停掉——单实例锁会拦住它。
- **多账号机器**：用记事本打开 `app\account.txt`，填一行要采集的账号目录名（见下文「多账号与切换保护」）。
- **首次 dry-run 看不到真实消息是正常的**：水位为空时以「当前最新」为起点（不回灌历史），`run-dry.bat` 通常只打 `[pass]` 与各会话的起点行。真实消息要 `start.bat` 常驻后新发一条验证。
- 用过之后这个目录就是敏感数据：`app\bridge\data\messages.json` 是明文聊天记录、`config.json` 含 familysql Token、`wechatauto_logs` 含账号与会话名。不要再把跑过的包压缩发给别人。
- `build_portable.bat` 存的是 **GBK(cp936)** 编码，用 UTF-8 编辑器改动会把中文行改坏（cmd 会把行截断后当命令执行）。

### 模式 B：分离（Docker 可选）

```bash
cd bridge
BRIDGE_TOKEN=$(python -c "import secrets;print(secrets.token_urlsafe(32))") docker compose up -d --build
.venv-bridge/Scripts/python.exe collector/host_collector.py --once --dry-run   # 宿主机采集器
```

`collector/verify_readonly.py` 可独立运行，复核只读边界（历史结果：仅加载只读模块，`get_new_messages` 源码无 INSERT/UPDATE/DELETE）。

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `BRIDGE_TOKEN` | 空 | Bearer Token，**建议必设**。空 = 仅限回环访问时接口不鉴权 |
| `BRIDGE_HOST` / `BRIDGE_PORT` | `127.0.0.1` / `8765` | 模式 A 监听地址 |
| `BRIDGE_URL` | `http://127.0.0.1:8765` | 模式 B 采集器推送目标 |
| `COLLECT_CHATS` | 空（全部会话） | 会话白名单，逗号分隔 wxid/chatroom |
| `COLLECTOR_STATE` | `~/.wechat-bridge/state.json` | 水位文件 |
| `POLL_INTERVAL` | `10` | 轮询间隔（秒） |
| `BATCH_LIMIT` | `200` | 单会话单批上限 |
| `FULL_SWEEP_EVERY` / `NICK_REFRESH_EVERY` | `30` / `30` | 全量扫描兜底 / 昵称刷新周期 |
| `WECHAT_DB_DIR` | 自动探测 | `xwechat_files` 根目录 |
| `WECHAT_ACCOUNT` | 空（自动） | 账号目录名。**多账号机器必须指定**（也可写在 `run_all.py` 同目录的 `account.txt`）：不指定时按「最近修改的 .db」挑，读失败还会静默切账号 |
| `MSG_ROW_FIX` | `1` | 补回 `server_id`（`source_id` 优先用 `srv-` 前缀）；`0` 关闭 |
| `SEED_ON_FIRST_RUN` | `1` | 无水位的会话以「当前最新」为起点，**不回灌历史**（种子当场落盘，只种一次；`0` = 旧行为，从最老的消息追到最新） |
| `BRIDGE_PERSIST` | `1` | `0` = 聊天记录只留内存，不写 `messages.json`（重启即清空） |
| `BRIDGE_TOKEN_DISABLE` | 空 | `1` = 关闭「非回环监听时自动生成 token」的保护（知情项） |

增量预筛：`session.db` 的 `last_timestamp` 未变的会话跳过查询，每 `FULL_SWEEP_EVERY` 轮全量兜底一次。

### 安全边界（仅限本机回环）

- **默认部署就是本机回环**（`BRIDGE_HOST=127.0.0.1`）：此时 `BRIDGE_TOKEN` 留空时接口不鉴权，这是刻意为之——本机面板即开即用。
- **若改成非回环监听**（`BRIDGE_HOST=0.0.0.0` 或局域网 IP）而没设 `BRIDGE_TOKEN`，代码会**自动生成一个 token 并落盘到 `bridge/data/bridge_token.txt`**，面板首次访问需在弹窗填入；也可用 `BRIDGE_TOKEN_DISABLE=1` 关闭此保护（知情项，等于把消息读取对局域网裸奔）。
- **无论如何，`bridge/data/` 里的 `messages.json`（明文聊天）、`config.json`（familysql Token）、`sessions.json`、`bridge_token.txt` 都是本机明文**。要远程访问面板，务必妥善管理 token，并意识到这些明文文件对任何能登录这台机器的人都可见。仅限个人自用设备，介意明文落盘可设 `BRIDGE_PERSIST=0`。

## familysql 投递（可选）

面板 **⚙ 设置** 配置：推送白名单勾选 + familysql 地址/Token/批量参数。**推送白名单是显式推送清单**：所有会话照常采集并显示在面板，只有勾选的会话才推送 familysql；不勾或名单为空 = 只进面板、一个都不推（宁可不推，不误推）。对下一条入库消息生效（已入库消息不变）。另有 `COLLECT_CHATS` 环境变量做部署级采集门控（默认不设 = 采集全部）。未配置 familysql 时消息仅入面板缓存。链路：入库 → 投递 → `POST {url}/api/inbox`（Bearer，按 `source_id` 幂等去重）→ 失败落盘 `familysql_queue.jsonl`，每 20 秒自动重投（**不等下一条新消息**）。语音/图片/视频只投占位，不投二进制。

面板内部去重按 `server_id` 优先、`local_id` 次之：`sort_seq` 是毫秒时间戳，同一会话同毫秒多条会算出相同的键，会造成「明明收到了、面板少一条」。

默认**收到即投**（`inbox_batch_size=1`），攒批只会把采集延迟再叠一层。与 master 插件同一套契约：

| 字段 | 规则 |
|---|---|
| `source` | `wechat-<号指纹>`（wxid 后 4 位）；无指纹时 `wechat`。**按账号区分，不按程序区分** |
| `source_id` | `<指纹>-srv-<server_id>` → `<指纹>-local-<shard>-<local_id>` → `<指纹>-hash-<摘要>` |
| `kind` | `text/voice/image/video/emoji/system/other`（与 master 同一张映射表；文件归 `other`） |
| `content` | 群消息剥掉 `wxid_xxx:` 前缀；引用/合并转发/链接/文件从 XML 取 `<title>` 与 `<refermsg>`，不投整段 XML |
| `invalid_ids` | 响应里判无效的条目标 `failed` 且**不重投**，面板可见 |

同一 familysql 接多个号时，每个号一个 `source`；**同一个群只挂一个号**，否则同一条群消息会被两个号各采一份，`is_self` 相反，在分析端分裂成两个发言人。

## 多端分流（一个号 → 多个分析端）

设置面板「会话分流」里配置：每条分流有名称、会话列表（`chat_key` 精确匹配）、会话名关键词（兜底）、地址、Token、启用开关。

| 规则 | 行为 |
|---|---|
| 命中几条分流 | 就投几个端。想让同一个群同时进「家庭」和「工作」，在两条分流里都勾上它即可（手动分配多端） |
| 未命中任何分流 | 默认投上面的「默认端」（`route_default=default`，不漏消息）；改成 `drop` 则只进面板 |
| 每条消息的端 | 入队时判定并固化，之后改配置不影响在途消息 |
| 一端不可达 | 只有它自己的条目落盘排队，其他端照常投；队列上限 `inbox_queue_max` **按端**计，互不挤占 |
| 分流改名/删除 | 在途队列里找不到原端 → 回退默认端（不静默丢） |
| `routes: []` | 完全走单端老路径，行为与升级前一致 |

投递状态按端记录：消息行 tooltip 显示「已投递 家庭、工作」，顶部 chip 显示各端入池数。

**两个端不能指向同一个 familysql 库**：同一会话只投一个端时没问题，一旦手动配了多端而两端共库，`source_id` 相同会被判 `duplicated` 丢掉一份。

已落盘的旧队列（v1，无端信息）升级后自动按默认端重投，不需要手工处理。

## 多账号与切换保护

本机若存在多个 `xwechat_files/<账号>/`，库默认「取最近修改的 `.db`」，读取失败还会切到另一个账号。这会把另一个号的聊天混进同一条投递链路，所以：

```bash
WECHAT_ACCOUNT=wxid_xxxx_124a python run_all.py   # 固定账号，启动即校验
```

便携包 / 双击 `start.bat` 没地方设环境变量：在 `run_all.py` 同目录（便携包里是 `app\account.txt`）新建 `account.txt`，写一行账号目录名即可，效果相同（环境变量优先）。构建只带全注释的模板，**不会**把仓库里填过的真实账号名打进产物。

不指定时：只有一个账号目录 → 自动选择可靠；有多个 → 日志打 `[warn] 本机有 N 个账号目录…已自动选中 X`。**两个号都有密钥缓存时，挑错了也读得通**（读的是另一个号的旧库），表现为一直在跑、心跳正常，却永远收不到当前登录号的消息——所以多账号机器必须固定。

水位文件（`~/.wechat-bridge/state.json`）带账号标记：换号登录后自动清空并以「当前最新」重新起算，不会把上一个号在相同会话（文件传输助手、共同联系人）上的起点套到新号上。

指定后：启动时账号不符直接退出；运行期被库切换则打印 `[error]`、跳过本轮采集并尝试重建，连续 30 次仍不恢复就停止（宁可停，不串号）。

## 自检清单

- [ ] 微信已登录（`xwechat_files/<账号>/db_storage/` 存在）
- [ ] 启动时看到两行 `[pass]`（审计钩子 + 只读边界）
- [ ] `--once --dry-run` 能打印消息且不推进水位
- [ ] `http://127.0.0.1:8765` 面板可见消息

## 已知现象

- **WAL 警告（已修复，2026-12-13）**：微信在线时 WAL 活跃写入，库里 `_merge_wal` 会改写 page 1 页数字段，导致 `quick_check` 失败并退回仅主库快照，表现为「几轮没有、之后一起出现」。`collector/wal_snapshot_fix.py` 已覆盖修正（只去掉页数改写，仍过 `quick_check`，不通过照旧退回主库），`WAL_MERGE_FIX=0` 可回退。详见 `docs/阶段总结-2026-12-13.md`。
- **实测记录**（2026-12-09，账号已脱敏）：`--once` 拉取 4 条真实消息推送桥，前端正确显示昵称与时间。
- **明文落盘知情项**：`data/messages.json` 与水位文件均为明文含聊天内容，仅建议个人设备自用；介意可设 `BRIDGE_PERSIST=0`（只留内存）。
