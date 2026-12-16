# 微信只读桥（wechat-bridge）

用 wechatauto-replica 的**纯 DB 只读路线**采集微信消息，本机浏览器面板展示，可选推送 familysql。

| 模式 | 适用场景 | 启动 |
|---|---|---|
| **A · 一体化单进程**（默认推荐） | 采集器与面板同机 | `python run_all.py` |
| **B · 分离模式**（可选） | 面板跑在别的机器/容器 | 采集器 HTTP 推送 → Docker 桥 |

采集必须在宿主机执行（提取密钥需读微信进程内存，Linux 容器内做不到）；Web 面板无此约束。

## 只读保证（三层强制）

1. **加载隔离**：只加载 `logger.py` 与 `db.py`，不加载 UI/发送模块
2. **运行时拦截**：审计钩子，pyautogui/uiautomation/cv2 等写模块一 import 即抛错
3. **启动自检**：断言进程内仅存在只读模块，越界立即退出

只调用只读方法；默认绑定 `127.0.0.1`；水位**成功入桥才提交**，失败回滚重推。

## 运行

### 安装

```bash
python -m venv .venv-bridge
.venv-bridge/Scripts/python.exe -m pip install --no-deps wechatauto-replica==1.3.0.3
.venv-bridge/Scripts/python.exe -m pip install cryptography colorama zstandard requests pywin32
```

版本钉死：微信大版本升级后密钥偏移可能失效，升级前先 dry-run 验证。

### 模式 A：一体化

```bash
python run_all.py                    # 前台运行，Ctrl+C 停止
pythonw run_all.py                   # 无窗口后台
python run_all.py --once --dry-run   # 单次试跑：打印但不入库、不推进水位
python run_all.py --web-only --demo  # 无微信环境预览面板（虚构数据）
```

单进程 = uvicorn Web（`127.0.0.1:8765`）+ 采集循环，数据目录 `bridge/data/`。

**单实例约束**：同机只允许一个实例（文件锁 `~/.wechat-bridge/bridge.lock`），第二个实例直接退出（退出码 2）。排障要并存加 `--allow-multi`。

### 一键启动 / 停止

```bash
pythonw launcher.py          # 已在跑 → 提示「已在运行」，只开面板
pythonw stop_bridge.py       # 按端口结束整棵进程树
pythonw launcher.py --autostart-on    # 开机自启
```

`--dry-run` 提示：不入库、不推进水位，但仍会启动 Web 桥并可能写 `sessions.json` / 初始化数据目录，非零副作用。

### 便携包（目标机无需装 Python）

```bash
build_portable.bat           # 产物：dist\wechat-bridge-portable\
```

内含 embeddable Python 3.11.9 + 最小依赖，双击 `start.bat` 即起，`stop.bat` 停止，`run.bat` 前台带日志。

- 依赖首次构建后回写 `vendor\pyenv-<版本>-amd64\`，重建离线可跑；强制重装就删该目录
- 产物不带真实数据（构建时清空 `bridge/data` 并自检，含消息/凭据即 `exit 1`）
- 换机水位从当前最新起算（`SEED_ON_FIRST_RUN`），不回灌历史
- 多账号机器：在 `app\account.txt` 填一行账号目录名
- 跑过的包目录含明文聊天记录与 Token，勿再分发
- `build_portable.bat` 为 GBK 编码，勿用 UTF-8 编辑器改动

### 模式 B：分离（Docker 可选）

```bash
cd bridge
BRIDGE_TOKEN=$(python -c "import secrets;print(secrets.token_urlsafe(32))") docker compose up -d --build
.venv-bridge/Scripts/python.exe collector/host_collector.py --once --dry-run
```

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `BRIDGE_TOKEN` | 空 | Bearer Token。空 = 仅限回环访问时不鉴权 |
| `BRIDGE_HOST` / `BRIDGE_PORT` | `127.0.0.1` / `8765` | 模式 A 监听地址 |
| `BRIDGE_URL` | `http://127.0.0.1:8765` | 模式 B 采集器推送目标 |
| `COLLECT_CHATS` | 空（全部） | 采集级会话白名单，逗号分隔 wxid/chatroom |
| `COLLECTOR_STATE` | `~/.wechat-bridge/state.json` | 水位文件 |
| `POLL_INTERVAL` | `10` | 轮询间隔（秒，面板可调 5–600） |
| `BATCH_LIMIT` | `200` | 单会话单批上限 |
| `FULL_SWEEP_EVERY` / `NICK_REFRESH_EVERY` | `30` / `30` | 全量扫描兜底 / 昵称刷新周期 |
| `WECHAT_DB_DIR` | 自动探测 | `xwechat_files` 根目录 |
| `WECHAT_ACCOUNT` | 空（自动） | 账号目录名，多账号机器必须指定 |
| `MSG_ROW_FIX` | `1` | 补回 `server_id` |
| `SEED_ON_FIRST_RUN` | `1` | 无水位会话以当前最新为起点，不回灌历史 |
| `BRIDGE_PERSIST` | `1` | `0` = 聊天记录只留内存 |
| `BRIDGE_TOKEN_DISABLE` | 空 | `1` = 关闭非回环自动生成 token 的保护 |

增量预筛：session 时间戳未变的会话跳过查询；消息库文件未变化不重建解密快照。

### 安全边界

- 默认回环部署：`BRIDGE_TOKEN` 留空即接口不鉴权（本机面板即开即用）
- 非回环监听且未设 Token：自动生成 token 落盘 `bridge/data/bridge_token.txt`，可用 `BRIDGE_TOKEN_DISABLE=1` 关闭
- `bridge/data/` 下 `messages.json` / `config.json` 等均为本机明文，仅限个人设备自用

## familysql 投递（可选）

面板 **⚙ 设置** 配置地址/Token/批量参数与**推送白名单**。

- **推送白名单**：勾选的会话推送 familysql；未勾选或名单为空 = 只进面板不推送。对下一条入库消息生效
- 未配置 familysql 时消息仅入面板缓存
- 链路：入库 → `POST {url}/api/inbox`（Bearer，按 `source_id` 幂等去重）→ 失败落盘 `familysql_queue.jsonl`，每 20 秒自动重投
- 语音/图片/视频只投占位，不投二进制

| 字段 | 规则 |
|---|---|
| `source` | `wechat-<号指纹>`（wxid 后 4 位），按账号区分 |
| `source_id` | `<指纹>-srv-<server_id>` → `<指纹>-local-<shard>-<local_id>` → `<指纹>-hash-<摘要>` |
| `kind` | `text/voice/image/video/emoji/system/other` |
| `content` | 群消息剥 `wxid:` 前缀；引用/链接/文件取 XML `<title>` 与 `<refermsg>`，不投整段 XML |
| `invalid_ids` | 判无效的条目标 `failed` 且不重投 |

同库多号时每个号一个 `source`；同一个群只挂一个号，否则同条消息被两号各采一份。

## 多端分流

设置面板「会话分流」：每条分流 = 名称 + 会话列表（精确匹配）+ 会话名关键词（兜底）+ 地址/Token + 启用开关。

- 命中几条就投几个端（同一群可同时进多个端）
- 未命中默认投「默认端」；策略改成 `drop` 则只进面板
- 每条消息的端在入队时固化，改配置不影响在途消息
- 队列上限按端计，互不挤占；分流删除后队列回退默认端，不静默丢
- 两端不能指向同一个 familysql 库（`source_id` 相同会被判重复丢弃一份）

## 多账号

本机有多个 `xwechat_files/<账号>/` 时必须固定账号，否则可能读到另一个号的库（表现为一直在跑却收不到消息）：

```bash
WECHAT_ACCOUNT=wxid_xxxx python run_all.py   # 或在 run_all.py 同目录建 account.txt
```

水位文件带账号标记：换号登录后自动清空重新起算；运行期账号不符连续 30 次不恢复即停止（宁可停，不串号）。

## 自检清单

- [ ] 微信已登录（`xwechat_files/<账号>/db_storage/` 存在）
- [ ] 启动日志见两行 `[pass]`（审计钩子 + 只读边界）
- [ ] `--once --dry-run` 能打印消息且不推进水位
- [ ] `http://127.0.0.1:8765` 面板可见消息

## 已知限制

- **投递确认分两段**：采集水位在「成功入桥」时提交，不等于已送达 familysql。跨重启只能恢复窗口内（`MAX_MESSAGES`）的 pending 消息，已滑出窗口的可能无法补采；靠 familysql 落盘队列 + 20 秒重投兜底
- WAL 快照修正已内置（`WAL_MERGE_FIX=0` 可回退），详见 `docs/阶段总结-2026-12-13.md`
