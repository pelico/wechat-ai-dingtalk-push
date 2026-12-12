# wechat-ai-dingtalk-push

[ChisBread/wechat-ai](https://github.com/ChisBread/wechat-ai) 的只读扩展 +familysql 家庭事实库桥接插件。

定制层与上游完全解耦——本仓库只包含插件源码、一层薄 Docker 叠加和两个补丁，上游更新后重新构建即可继承全部修复。

## 架构（hub-and-spoke）

```
微信官方客户端（小号，只读姿态）
  └─ wechat-ai（上游，只读 DB 读消息）
       └─ dingtalk-push-plugin（本仓库，纯桥，双轨制）
            ├─ 建议轨：白名单/闲聊跳过 → 智能聚合（静默 15s 出批次，活跃顺延至硬顶 90s）
            │         → 投递 familysql 分析 → 分级推送（【需回应】完整建议 /【无需回应】一行轻通知）
            ├─ 归档轨：所有消息（含我方回复）进对话段缓冲
            │         → 双方停顿 ≥60s 或段长 ≥600s 结算 → 整段合并 1 条候选（零 LLM）→ 入库白名单过滤 → status=raw
            └─ 非文本消息（语音/图片 XML 原文）直接跳过，不进分析也不进候选
                 ↓
            familysql（全部智能在这边，见其 README 4.8 节）
              ├─ 人物归一化（别名）+ 三通道事实召回 + LLM 顺序故障退避
              ├─ 钉钉推送（分级）+ 事实候选人工审核 + 每周家庭动态周报
              └─ 请求日志页：每次投递的召回事实/模型退避链/耗时全程可查
```

## 原则（红线）

- **只读**：插件只消费消息，绝不调用 RPA 写操作；容器默认 `WECHAT_AI_MCP_WRITE_ENABLED=false` / `ADMIN_ENABLED=false`
- **旁路**：AI 建议只进钉钉，永不回流微信输入框
- **网络**：不暴露公网。默认仅回环；2026-12-12 起按机主决定放开到局域网——8200（桥管理台，API 带 token）、3100/3101（微信远程窗口，有登录墙），MCP 8100 仍仅回环
- **人审**：事实入库必经 familysql 审核，AI 不代填 severity_self
- **特权边界（知情项）**：容器 `privileged: true` 是上游镜像（微信桌面 + Selkies 远程桌面）的运行要求，特权容器边界≈宿主 root，这是本方案容器隔离强度的真实上限；靠"仅内网 + 小号 + 只读 env 闸门（写/管理关闭，物理无发送能力）+ 零智能桥"补偿。换用任何能降权的运行方式前，此条不可视为已缓解
- **凭据防呆（fail-closed）**：compose 内置 token-guard 闸门——`.env` 缺失、凭据为空或仍是 `__PASS__`/`__TOKEN__` 占位符时拒绝启动；build.sh 同样硬检查。禁止占位符凭据上线

## 换设备恢复步骤（Runbook）

```bash
git clone https://github.com/pelico/wechat-ai-dingtalk-push.git
cd wechat-ai-dingtalk-push
./build.sh          # 自动生成 .env（随机凭据）→ 本地构建 arm64 → compose up
# 或 CI 产物路径：
cp .env.example .env   # 或用 build.sh 生成
IMAGE=ghcr.io/pelico/wechat-ai-dingtalk:latest docker compose pull && \
IMAGE=ghcr.io/pelico/wechat-ai-dingtalk:latest docker compose up -d
```

登录态在 `./config` 卷里（跟随目录走，拷贝目录 = 免扫码迁移）。新设备首次启动后浏览器 `https://localhost:3101` 扫码登录小号。

### 换设备 Checklist

- [ ] `build.sh` 或 CI 镜像跑通（Apple Silicon 必须本地构建或用本仓库 CI 的 arm64 产物，**ghcr 上游只有 amd64**）
- [ ] 两个补丁自动应用成功（build.sh 输出里有 `[patch] 已应用 ...`）
- [ ] familysql 另行部署（见 pelico/familysql 仓库），插件 config 里 `familysql_url: http://host.docker.internal:18080`
- [ ] 钉钉 webhook：插件侧已移除，统一配在 familysql（compose env `FAMILYSQL_NOTIFY_WEBHOOK/SECRET` 或 familysql UI 设置页）
- [ ] 管理台 `http://localhost:8200`：白名单/角色/聚合参数按需重配（config/config.yaml 会随目录走，拷贝迁移可免）

## 对上游的改动记录（patches/）

| 补丁 | 问题 | 方案 | 幂等性 |
|---|---|---|---|
| `arm64-sqlcipher.patch` | `sqlcipher3-binary` 无 arm64 Linux wheel，pip 装不上 | Dockerfile 装编译依赖 + 改 requirements 用源码构建 | build.sh 先 grep `sqlcipher3-binary`，已应用则跳过 |
| `window-init-gate.patch` | 登录等待期 bot 每 3s 截屏做视觉找窗口，CPU 热点（纯读模式完全不需要它，消息走 DB） | bot.py 加 `WECHAT_AI_WINDOW_INIT` 开关，compose 里置 `0` | build.sh 先 grep `WECHAT_AI_WINDOW_INIT`，已应用则跳过 |

补丁应用失败（上游结构大改）时 build.sh 打警告但继续构建——此时读上游 diff 手动合入。上游 `git pull` 后工作树不干净是正常状态（补丁留在树里）。

## config 相对上游的偏离（config.example.yaml 有注释）

| 键 | 上游默认 | 我们 | 原因 |
|---|---|---|---|
| `database.key_retry_interval` | 10 | **60** | 登录前恢复循环每 10s 全量扫微信进程内存找密钥 = 周期性 CPU 尖峰；60s 降为 1/6，登录后无影响 |
| `visual_message.enabled` | true | **false** | DB 可用时不启用视觉兜底读消息，省 CPU |
| `SELKIES_MANUAL_WIDTH/HEIGHT`（env） | 1920/1916 | **1600/900** | Selkies 串流分辨率：像素量直接决定编码 CPU；1080p 观感的平衡选择 |
| `WECHAT_AI_WINDOW_INIT`（env） | 1 | **0** | 见上表补丁 |
| 端口 | 0.0.0.0 | **127.0.0.1** | 不暴露局域网/公网 |
| `rpa.*` / 写开关 | — | 不动 | 只读姿态，写能力物理关闭 |

## 脚本

| 脚本 | 作用 | 影响微信进程 |
|---|---|---|
| `build.sh` | pull 上游 → 应用补丁 → 本地构建 arm64 基座+插件 → compose up | **重启**（静默重连，登录态在卷里） |
| `debug.sh` | 只重装插件包 + pkill bot（上游 start-bot.sh 崩溃自拉）→ 管理台重启 | **不动**（10 秒级热重载） |

日常调试用 `debug.sh`；只有上游更新/补丁变更才 `build.sh`。

## 踩坑记录（血泪经验）

1. **CPU 诊断假象**：`docker top` 的 %CPU 是进程生命周期累计平均，bot 启动加载 OCR/YOLO 模型会把数字抬高到 30%+；看真实开销要进容器 `top -b` 或 `docker stats` 瞬时值 + `py-spy dump` 看线程是否 idle
2. **空闲 CPU 构成**：selkies（有浏览器连着 3101 时 10-18%）+ Xvfb；**不开串流页面会自动降到 1-2%**。挂机时关掉 3101 标签页
3. **登录前尖峰**：`Database still unavailable` 日志 = 恢复循环在扫内存找密钥，属正常，被 key_retry_interval=60 压制；扫码登录后循环自动退出
4. **LLM profile 顺位**：familysql live API 取**第一个激活**的 profile（ORDER BY id）；多个激活时坏模型排前面 = 全链路 502。**保持只有一个激活**
5. **钉钉限流**：familysql 推送出口自带 18 条/分钟滑动窗口限流，超限的分析入库但推送丢弃
6. **管理台保存覆盖**：表单提交是全量字段，旧版本从空表单保存会抹掉未展示字段（已修：加载后表单带全量旧值）；新设备打开设置页先确认 familysql_url 还在再保存
7. **推送凭据**：GitHub PAT 用一次性 URL 内嵌 push（或自己终端跑 `git push` 输入凭据）；聊天里发过的 token 记得轮换
8. **家庭对话 vs 非家庭**：推送白名单（chat_allowlist）管推送范围，归档白名单（archive_allowlist）独立管事实库来源，防工作对话污染家庭事实库
9. **微信登录风险**：容器重启=静默重连（同设备恢复会话），不是新设备扫码；高频重启循环才危险，所以调试全部走 debug.sh
10. **切号后消息空转**：切换微信账号时服务循环一次，但 bot 监听器仍持旧号密钥（消息表静默空转不报错）——**切号后必须 `./debug.sh` 热重启 bot**（accounts/keys/contacts 数量在管理台能核对）
11. **重建容器后插件版本回退**：插件代码靠 volume 只读挂载 + debug.sh 生效；`docker compose up -d`（改 env/分辨率等）重建容器后跑的是**镜像内旧版插件**——**每次 compose 重建后必须补一次 `./debug.sh`**
12. **分辨率与 CPU**：Selkies 编码开销 ≈ 像素量，只在浏览器连着 3101 时产生；挂机（无浏览器）时几乎不编码。当前默认 1600×900（实测比 1920×1916 省约 55%，文字仍可读）
10. **切号后必须重启 bot**：在 3101 切换微信账号后，bot 监听器仍持有**旧账号**的密钥/消息表句柄——服务循环照常跑，但消息流会**静默空转**（不报错、不更新）。切号后必须 `./debug.sh` 热重启 bot（微信进程不动），重启后看管理台 accounts/keys/contacts 数量翻倍才算接上新号

## 与上游同步

上游仓库更新后：CI 产物路径重跑 Actions；本地路径重跑 `./build.sh`（自动 pull 上游 + 重放补丁）。微信大版本升级后先小号验证上游适配情况再上主环境。

## 结构

```
├── pyproject.toml            # 插件包定义，entry point: wechat_ai.plugins → dingtalk-push-plugin
├── src/wechat_ai_dingtalk/   # 插件源码（plugin.py 桥逻辑 / webui.py 管理台）
├── patches/                  # 对上游的两个补丁（见上表）
├── Dockerfile                # FROM wechat-ai-base + pip install 插件（几秒钟）
├── docker-compose.yml        # 运行编排，端口仅绑 127.0.0.1，WECHAT_AI_WINDOW_INIT=0
├── config.example.yaml       # 运行时配置模板（只读姿态 + 插件 + 偏离注释）
├── build.sh                  # 本地一键构建启动（含补丁重放）
├── debug.sh                  # 插件热重载（微信不动）
└── .github/workflows/        # arm64 镜像自动构建发布
```
