# wechat-ai-dingtalk-push

[ChisBread/wechat-ai](https://github.com/ChisBread/wechat-ai) 的只读扩展 + familysql 家庭事实库纯桥插件。

定制层与上游完全解耦——本仓库只包含插件源码、一层薄 Docker 叠加和两个补丁，上游更新后重新构建即可继承全部修复。

## 架构（纯桥）

```
微信官方客户端（小号，只读姿态）
  └─ wechat-ai（上游，只读 DB 读消息）
       └─ dingtalk-push-plugin（本仓库，零智能纯桥）
            白名单 → 每条消息（含我方回复/单字/语音占位）收到即投 familysql 资料池
            失败落磁盘队列（jsonl，容量 5000）择机补投；管理台 8200（消息流水/白名单/投递参数/队列水位）
            ↓
       familysql（全部分段/归纳/分析/推送在这边，见其仓库）
```

## 原则（红线）

- **只读**：插件只消费消息，绝不调用 RPA 写操作；容器 `WECHAT_AI_MCP_WRITE_ENABLED=false` / `ADMIN_ENABLED=false`
- **旁路**：AI 建议只进钉钉，永不回流微信输入框
- **网络**：不暴露公网。默认仅回环；2026-12-12 起按机主决定放开到局域网——8200（桥管理台，API 带 token）、3100/3101（微信远程窗口，有登录墙），MCP 8100 仍仅回环
- **人审**：事实入库必经 familysql 审核
- **特权边界（知情项）**：容器 `privileged: true` 是上游镜像（微信桌面 + Selkies 远程桌面）的运行要求，特权容器边界≈宿主 root，这是容器隔离强度的真实上限；靠"仅内网 + 小号 + 只读 env 闸门（物理无发送能力）+ 零智能桥"补偿
- **凭据防呆（fail-closed）**：compose 内置 token-guard 闸门——`.env` 缺失、凭据为空或仍是 `__PASS__`/`__TOKEN__` 占位符时拒绝启动；build.sh 同样硬检查

## 换设备恢复步骤（Runbook）

```bash
git clone https://github.com/pelico/wechat-ai-dingtalk-push.git
cd wechat-ai-dingtalk-push
./build.sh          # 自动生成 .env（随机凭据）→ 本地构建 arm64 → compose up
# 或 CI 产物路径：
cp .env.example .env   # 或用 build.sh 生成（占位符凭据会被 token-guard 拒绝）
IMAGE=ghcr.io/pelico/wechat-ai-dingtalk:latest docker compose pull && \
IMAGE=ghcr.io/pelico/wechat-ai-dingtalk:latest docker compose up -d
```

登录态在 `./config` 卷里（跟随目录走，拷贝目录 = 免扫码迁移）。新设备首次启动后浏览器 `https://localhost:3101` 扫码登录小号。

Checklist：

- [ ] Apple Silicon 必须本地构建或用本仓库 CI 的 arm64 产物（**ghcr 上游只有 amd64**）
- [ ] build.sh 输出有 `[patch] 已应用 ...`（补丁失败现在是硬门禁，不会带病构建）
- [ ] familysql 另行部署（见 pelico/familysql 仓库），插件 config 里 `familysql_url: http://host.docker.internal:18080`
- [ ] 钉钉 webhook 统一配在 familysql（compose env `FAMILYSQL_NOTIFY_WEBHOOK/SECRET` 或其 UI 设置页）
- [ ] 管理台 `http://localhost:8200`：白名单/投递参数（config/config.yaml 随目录走，拷贝迁移可免）

## 对上游的改动（patches/）

| 补丁 | 问题 | 方案 | 幂等性 |
|---|---|---|---|
| `arm64-sqlcipher.patch` | `sqlcipher3-binary` 无 arm64 Linux wheel | Dockerfile 装编译依赖 + 源码构建 | build.sh grep 已应用则跳过 |
| `window-init-gate.patch` | 登录等待期高频截图 CPU 热点（纯读不需要，消息走 DB） | bot.py 加 `WECHAT_AI_WINDOW_INIT` 开关，compose 置 `0` | build.sh grep 已应用则跳过 |

补丁应用失败（上游结构大改）时 build.sh **直接报错退出**（window-init-gate 开关本身是补丁加的，失败=静默退化），人工适配后重跑。上游 `git pull` 后工作树不干净是正常状态（补丁留在树里）。

## config 相对上游的偏离（config.example.yaml 有注释）

| 键 | 上游默认 | 我们 | 原因 |
|---|---|---|---|
| `database.key_retry_interval` | 10 | **60** | 登录前恢复循环周期性扫内存找密钥 = CPU 尖峰，降频 |
| `visual_message.enabled` | true | **false** | DB 可用时不启用视觉兜底读消息 |
| `SELKIES_MANUAL_WIDTH/HEIGHT`（env） | 1920/1916 | **1600/900** | 串流编码开销 ≈ 像素量，省约 55% |
| `WECHAT_AI_WINDOW_INIT`（env） | 1 | **0** | 见补丁表 |
| 端口 | 0.0.0.0 | 局域网按需放开（8200/3100/3101），MCP 8100 仅回环 | 见红线 |
| `rpa.*` / 写开关 | — | 不动 | 只读姿态，写能力物理关闭 |

## 脚本

| 脚本 | 作用 | 影响微信进程 |
|---|---|---|
| `build.sh` | pull 上游 → 应用补丁 → 构建 arm64 基座+插件 → compose up | **重启**（静默重连，登录态在卷里） |
| `debug.sh` | 从挂载源码 pip 重装插件 + pkill bot（s6 自动拉起）→ 管理台重启 | **不动**（10 秒级热重载） |

**改插件代码的两条路**：`docker build -t wechat-ai-dingtalk:latest .`（持久化进镜像）或临时验证用 debug.sh（pip 重装进 site-packages + 重启 bot）。注意：**插件运行时加载的是镜像构建时装进 site-packages 的代码，/plugins-src 只读挂载本身不被加载**——`docker compose up -d` 重建容器跑的是当时镜像里的版本，改完 src 没重建镜像就重建容器 = 回退旧代码。

## 踩坑记录

1. **CPU 看法**：`docker top` 的 %CPU 是生命周期累计平均；看真实开销用 `docker stats` 瞬时值。空闲开销来自 selkies（**只在浏览器连着 3101 时 10-18%**，关标签页自动降到 1-2%）+ Xvfb
2. **登录前尖峰**：`Database still unavailable` 日志 = 恢复循环在扫内存找密钥，属正常（key_retry_interval=60 压制）；扫码登录后自动退出
3. **LLM profile 顺位**：familysql live API 取第一个激活的 profile，**保持只有一个激活**，坏模型排前面 = 全链路 502
4. **钉钉限流**：familysql 推送出口自带 18 条/分钟滑动窗口，超限入库但推送丢弃
5. **切号后必须重启 bot**：切微信账号后 bot 仍持旧号密钥，消息流**静默空转不报错**——切号后 `./debug.sh`（管理台 accounts/keys/contacts 数量核对）
6. **重建容器与插件版本**：见上节"改插件代码的两条路"，改 src 后务必 build 镜像或 debug.sh
7. **微信登录风险**：容器重启=同设备静默重连，不是新设备扫码；高频重启循环才危险
8. **推送凭据**：PAT 用一次性 URL 或自己终端 push；聊天里发过的 token 记得轮换

## 与上游同步

上游更新后：CI 路径重跑 Actions；本地路径重跑 `./build.sh`（自动 pull 上游 + 重放补丁）。微信大版本升级后先小号验证再上主环境。

## 结构

```
├── pyproject.toml            # 插件包定义，entry point: wechat_ai.plugins → dingtalk-push-plugin
├── src/wechat_ai_dingtalk/   # 插件源码（plugin.py 桥逻辑 / webui.py 管理台）
├── patches/                  # 对上游的两个补丁（见上表）
├── Dockerfile                # FROM wechat-ai-base + pip install 插件
├── docker-compose.yml        # 运行编排（token-guard 闸门 + 端口策略）
├── config.example.yaml       # 运行时配置模板（只读姿态 + 插件 + 偏离注释）
├── build.sh                  # 本地一键构建启动（含补丁重放与凭据检查）
├── debug.sh                  # 插件热重载（微信不动）
└── .github/workflows/        # arm64 镜像自动构建发布
```
