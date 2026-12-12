# 微信只读桥（wechat-bridge）

目标：用 wechatauto-replica 的**纯 DB 只读路线**采集微信消息，在本机浏览器面板展示。

**两种运行模式**：

- **模式 A · 一体化单进程（推荐，默认）**：采集器与面板在同一台 Windows 机器，
  `python run_all.py` 一条命令启动，无需 Docker
- **模式 B · 分离模式（Docker）**：面板要跑在别的机器/容器时才用，
  采集器经 HTTP 推送到远端桥

## 架构与红线

### 模式 A：一体化单进程（默认）

```
Windows 单机 · 一个 python 进程
┌──────────────────────────────────────────────┐
│ run_all.py                                    │
│  ├─ 主线程：只读采集循环                        │
│  │    wechatauto.db（只读模块，内存取钥）        │
│  │    └─ 进程内直存 ingest_messages()           │
│  └─ 后台线程：uvicorn Web（127.0.0.1:8765）     │
│       /api/messages · /api/stats · 前端面板     │
└──────────────────────────────────────────────┘
```

### 模式 B：分离（Docker，可选）

```
Windows 宿主机                              Docker 容器
┌──────────────────────────┐              ┌────────────────────┐
│ 微信官方客户端（正常运行）  │              │  桥服务（FastAPI）  │
│   ↓ 只读内存扫描取密钥     │              │  /api/ingest 接收  │
│ wechatauto.db（只读模块）  │  HTTP POST   │  /api/messages     │
│ host_collector.py ────────┼─────────────>│  前端页面 :8765    │
└──────────────────────────┘              └────────────────────┘
```

**为什么采集必须在宿主机**：wechatauto-replica 提取密钥需要读取宿主机微信进程
内存（OpenProcess + ReadProcessMemory），Linux 容器内无法访问宿主机进程。
Web 面板没有这个约束——所以同机就合并为一个进程（模式 A），
只有面板要部署到别的机器时才拆开走 HTTP（模式 B）。

**只读红线（三层强制，不再依赖自觉）**：

1. **加载隔离**：采集器用 `importlib` 构造空包壳，绕过 `wechatauto/__init__.py`
   （该文件会 import wx(UIA发送)/guia/moment/media 全部模块），只加载
   `logger.py` 与 `db.py`，`__init__.py` 永不执行
2. **运行时拦截**：`sys.addaudithook` 挂 import 审计钩子，任何被禁止的 import
   （pyautogui/uiautomation/winrt/comtypes/cv2 以及 wechatauto 的写模块）当场抛
   ImportError，代码改错也会 fail-fast 而不是静默加载
3. **启动自检**：建库后断言进程内只存在
   `['wechatauto', 'wechatauto.db', 'wechatauto.logger', 'wechatauto.param']`，
   越界立即退出（`verify_readonly.py` 可独立运行做同样验证）

- 只调用 `get_new_messages`、`get_sessions`、`get_nickname` 等只读方法
- 桥服务端口绑定 `127.0.0.1`，不暴露局域网/公网
- **鉴权**：设置 `BRIDGE_TOKEN` 后，除 `/api/health` 与静态页外的**全部接口（含 GET 消息读取）**
  都要求 Bearer Token——消息内容属于隐私，读接口不裸奔；前端首次访问会弹窗要 token，
  存 localStorage，401 自动重新询问
- 水位语义：**推送成功才提交**；推送失败自动回滚下轮重推；`--dry-run` 不推送、
  不推进水位（旧的"dry-run 会吃掉一批消息"问题已修复）

## 前端面板功能

- 会话侧栏（按窗口内消息数排序）+ 消息按天分组展示
- 搜索（内容/发送者，服务端过滤）+ 消息类型筛选 chips（按实际类型动态生成）+ 分页「加载更早」
- 新消息高亮闪烁、标题角标 `(N)` 未读、可选提示音（默认关，WebAudio 本地生成，无外部资源）
- 采集器心跳显示：`/api/stats` 的 `last_ingest_at`，超过 2 分钟未推送变警示色
- 导出当前筛选结果为 JSON / CSV（CSV 带 BOM，Excel 直开不乱码）
- 后台标签页自动暂停轮询，回到前台立即刷新一次
- 全部资源本地内联，无 CDN/外链，离线可用

## 目录

- `run_all.py` — 一体化入口：采集 + Web 单进程（模式 A）
- `collector/host_collector.py` — 只读采集器（增量轮询；模式 A 进程内直存 / 模式 B HTTP 推送）
- `collector/verify_readonly.py` — 独立只读边界验证脚本
- `bridge/` — FastAPI 桥服务 + 前端 + Dockerfile + docker-compose.yml（模式 B）

## 运行（两种模式）

### 模式 A：一体化单进程（推荐——采集器与面板同机，无需 Docker）

```bash
python run_all.py            # 前台运行，Ctrl+C 停止
pythonw run_all.py           # Windows 无窗口后台运行
python run_all.py --once --dry-run
python run_all.py --web-only --demo   # 无微信环境只起面板（虚构演示数据，预览 UI 用）
```

单进程 = uvicorn Web 线程（`127.0.0.1:8765`）+ 只读采集主循环，
消息**进程内直存**（无 HTTP 中转）。数据目录默认 `bridge/data/`，
环境变量与分离模式完全共用（`BRIDGE_HOST` / `BRIDGE_PORT` 可覆盖监听地址）。
采集循环单轮异常不会带崩 Web 服务；Ctrl+C 两者一起退出。

### 模式 B：分离模式（面板要跑在别的机器/Docker 时用）

#### 1. 启动桥服务（Docker）

```bash
cd bridge
BRIDGE_TOKEN=$(python -c "import secrets;print(secrets.token_urlsafe(32))") docker compose up -d --build
```

浏览器打开 `http://127.0.0.1:8765`。未设置 `BRIDGE_TOKEN` 时桥服务启动会打警告。

### 2. 采集器依赖安装（宿主机，最小化）

**不要**直接 `pip install wechatauto-replica`——那会把 pyautogui / opencv /
uiautomation / winrt OCR 等发送能力依赖全部装进环境（虽然不会被 import，但不必要）。
用 `--no-deps` 只装 db.py 真正需要的：

```bash
python -m venv .venv-bridge
.venv-bridge/Scripts/python.exe -m pip install --no-deps wechatauto-replica==1.3.0.3
.venv-bridge/Scripts/python.exe -m pip install cryptography colorama zstandard requests pywin32
```

> `pywin32` 用于密钥缓存的 DPAPI 加密（缺省会退回明文缓存，建议保留）；
> `zstandard` 用于长文本消息解压（可选但建议）。
> 版本请**钉死**：微信大版本升级后密钥提取偏移可能失效，升级 wechatauto-replica
> 前先在测试环境跑 `--once --dry-run` 验证。

### 3. 运行采集器（宿主机）

```bash
# 先单次试跑，只打印不推送、不推进水位（dry-run）
.venv-bridge/Scripts/python.exe collector/host_collector.py --once --dry-run

# 确认无误后启动常驻推送
.venv-bridge/Scripts/python.exe collector/host_collector.py
```

### 4. 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `BRIDGE_URL` | `http://127.0.0.1:8765` | 桥服务地址（模式 B 采集器推送目标） |
| `BRIDGE_TOKEN` | 空 | 桥服务 Bearer Token，建议必设 |
| `BRIDGE_HOST` / `BRIDGE_PORT` | `127.0.0.1` / `8765` | 模式 A 一体化监听地址 |
| `COLLECTOR_STATE` | `~/.wechat-bridge/state.json` | 水位文件路径 |
| `POLL_INTERVAL` | `10` | 轮询间隔（秒） |
| `BATCH_LIMIT` | `200` | 单会话单批最多拉取条数 |
| `COLLECT_CHATS` | 空（全部会话） | 会话白名单，逗号分隔 username（`wxid_*` / `*@chatroom`） |
| `FULL_SWEEP_EVERY` | `30` | 每 N 轮全量扫描一次（增量预筛的兜底窗口；1 = 每轮全量） |
| `NICK_REFRESH_EVERY` | `30` | 每 N 轮刷新一次昵称映射 |
| `WECHAT_DB_DIR` | 自动探测 | 微信数据目录（`xwechat_files` 根目录） |

增量预筛：`session.db` 的 `last_timestamp` 没变的会话直接跳过消息查询，
500 个会话不再每轮全查；`FULL_SWEEP_EVERY` 轮兜底一次全量扫描，防极端漏读。
`state.json` 兼容旧格式（新增 `session_last_time` 字段自动迁移）。

## 便携包（免安装，推荐分发方式）

不想装 Python/venv 时，在仓库根目录双击或执行：

```bat
build_portable.bat
```

自动生成 `dist\wechat-bridge-portable\`（官方 embeddable Python 64 位 + 最小依赖 +
本项目文件 + 启动脚本），解压即用、免安装、无 PyInstaller 杀软误报问题。
产物里：`run.bat` 启动面板+采集，`run-dry.bat` 单次 dry-run（首次使用
**必须先跑 dry-run 并按 `docs/真机验证纪律-小号先行.md` 执行**），文档在 `docs\`。
微信大版本升级后更新方式：重跑 `build_portable.bat` 即重建。

## familysql 资料池投递（与 master 管理台同构）

面板 **⚙ 设置** 里可配置，保存即热重载（配置持久化到 `bridge/data/config.json`）：

- **会话白名单**：从会话列表勾选；不勾 = 收全部。采集器每轮从 `/api/config`
  拉取，保存后下一轮生效（`COLLECT_CHATS` 环境变量仅作初始默认值）。
- **familysql 推送**：服务地址 + Token（APP_TOKEN）+ 批量大小 + 最长等待 +
  磁盘队列上限。未启用/未配置时消息仅入面板缓存（消息卡显示"不投递"）。

投递链路（契约对齐 master 插件）：

```
消息入库 → 入缓冲（pending）→ 攒够批量 / 超过最长等待 / 手动立即投递
  → POST {familysql_url}/api/inbox（JSON 数组，Bearer token）
      ├─ 成功 → 消息卡标「已投递」
      └─ 失败 → 追加磁盘队列 familysql_queue.jsonl（一行一条，超出上限丢最旧）
                → 服务恢复后自动重投，成功后状态回写并清空对应行
```

- **连接测试**：`GET {familysql_url}/api/metadata`（200=ok 并显示人物数，401=token 不对）
- **立即投递**：面板按钮或 `POST /api/flush-now`（先重试磁盘队列，再冲缓冲）
- **消息卡角标**：已投递 / 待投递 / 落盘队列 / 跳过 / 不投递
- **inbox 记录**：`source=wechat-win`，`source_id=local-{shard}-{local_id}`
  （缺省按内容合成 hash），familysql 按 source_id 幂等去重，重复投递安全
- 语音只留时长占位 `[语音 ~Ns]`；系统消息加 `[系统]` 前缀；图片/视频/表情
  只投类型占位（与 master 一致，不投二进制）

## 自检清单

- [ ] 微信已登录（数据目录存在 `xwechat_files/<账号>/db_storage/`）
- [ ] 启动采集器时看到 `[pass] import 审计钩子已安装` 与 `[pass] 只读模块边界成立`
- [ ] `host_collector.py --once --dry-run` 能打印消息（且不推进水位）
- [ ] 浏览器 `http://127.0.0.1:8765` 能看到消息
- [ ] Docker 桥服务重启后消息仍在（volume 持久化）

## 只读边界验证（已通过）

`collector/verify_readonly.py` 验证结果：

```
已加载的 wechatauto 模块: ['wechatauto', 'wechatauto.db', 'wechatauto.logger', 'wechatauto.param']
[PASS] 未加载任何写/界面/朋友圈/媒体模块
[PASS] get_new_messages 源码无 INSERT/UPDATE/DELETE
```

## 状态

- [x] 桥服务 API + 前端（`/api/ingest` → `/api/messages` → 页面渲染）
- [x] 只读采集器（三层红线：加载隔离 / 运行时拦截 / 启动自检）
- [x] Docker 配置（端口绑 127.0.0.1，volume 持久化）
- [x] **真实微信登录后端到端验证通过**（2026-12-09）
- [x] 水位提交语义修复（推送成功才提交；dry-run 不吃消息）
- [x] 增量预筛 + 昵称缓存 + 会话白名单（2026-12-12 工程改进）
- [x] 前端面板完善：搜索/类型筛选/分页/按天分组/新消息高亮/心跳/导出/全接口鉴权（2026-12-12）
- [x] 一体化模式 `run_all.py`：采集+Web 单进程，个人 Windows 免 Docker（2026-12-12）

实测结果：登录后 `auto_detect_db_dir()` 返回 `xwechat_files` 目录，
`list_accounts()` 检测到账号 `wxid_****（已脱敏）`；
`host_collector.py --once` 成功拉取 4 条真实消息并推送到桥，前端正确显示昵称与时间。

### 已知现象

- **WAL 合并警告**：`WAL 合并失败（微信持续写入），改用仅主库快照（可能缺少最近消息）`。
  这是 wechatauto 对 SQLCipher `-wal` 文件的只读处理策略——微信在线时 WAL 处于活跃写状态，
  无法取得一致快照，于是退回主库。后果是**最近几秒的消息可能延迟到下次 checkpoint 才可见**，
  不影响已落盘消息，也不涉及任何写操作。轮询模式下一条消息最坏延迟一个 checkpoint 周期。
- **昵称解析**：采集器用 `get_nickname()` / `get_self_info()` 生成 `user_name` / `sender_name`
  （按 `NICK_REFRESH_EVERY` 缓存刷新），前端优先显示昵称，wxid 保留在 `user` /
  `sender_username` 字段供追溯。
- **明文落盘知情项**：桥的 `data/messages.json` 与采集器水位文件均为明文，
  含聊天内容/会话名，仅建议个人设备自用。
