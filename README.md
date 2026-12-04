# wechat-ai-dingtalk-push

[ChisBread/wechat-ai](https://github.com/ChisBread/wechat-ai) 的只读扩展：钉钉推送 + LLM 分析插件。

定制层与上游完全解耦——本仓库只包含插件源码和一层薄 Docker 叠加，上游更新后重新构建即可继承全部修复。

## 原则

- **只读**：插件只消费消息事件，绝不调用 RPA 写操作；容器默认 `WECHAT_AI_MCP_WRITE_ENABLED=false`
- **旁路**：AI 分析结果只推送到钉钉，永不回流微信输入框
- **内网**：所有端口绑定 `127.0.0.1`，不暴露公网

## 使用

### 方式一：用 CI 产物（推荐）

push 到 GitHub 后 Actions 自动构建 arm64 镜像并发布到 GHCR，部署只需：

```bash
cp .env.example .env   # 填好密码/token（或跑 build.sh 自动生成）
cp config.example.yaml config/config.yaml
# 填好 config/config.yaml 里 plugins.dingtalk-push-plugin 的 webhook_url / llm_* 配置
IMAGE=ghcr.io/<owner>/wechat-ai-dingtalk:latest docker compose up -d
```

### 方式二：本地构建

```bash
./build.sh
```

首次启动后：

1. 浏览器打开 `https://localhost:3101`（Selkies 远程桌面），扫码登录微信
2. 管理台 `http://localhost:8100/dashboard` 确认数据库可用、插件已加载
3. 钉钉群里创建自定义机器人（安全设置选"加签"），把 webhook 和密钥填入 `config/config.yaml` 的 `plugins.dingtalk-push-plugin` 段

## 插件行为

每收到一条他人消息：过滤（跳过自己/系统消息/拍一拍/表情包/短消息/群聊可选）→ 可选 LLM 分析（OpenAI 兼容接口，支持 Ollama 本地模型）→ 钉钉 markdown 推送（心态分析 + 3 条回复建议）。LLM 未配置或失败时降级为只推原文。

配置见 `config.example.yaml` 的 `plugins.dingtalk-push-plugin` 段，支持热重载。

## 与上游同步

上游仓库更新后：

- CI 产物路径：重跑 GitHub Actions（或等下次 push），基础镜像自动带上上游修复
- 本地路径：重跑 `./build.sh`（脚本会先 `git pull` 上游）

## 结构

```
├── pyproject.toml            # 插件包定义，entry point: wechat_ai.plugins → dingtalk-push-plugin
├── src/wechat_ai_dingtalk/   # 插件源码
├── Dockerfile                # FROM wechat-ai-base + pip install 插件（几秒钟）
├── docker-compose.yml        # 运行编排，端口仅绑 127.0.0.1
├── config.example.yaml       # 运行时配置模板（只读姿态 + 插件配置）
├── build.sh                  # 本地一键构建启动
└── .github/workflows/        # arm64 镜像自动构建发布
```
