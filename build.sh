#!/usr/bin/env bash
# 一键构建并启动（本地 arm64 Mac）。
# 日常运行只需: docker compose pull && IMAGE=ghcr.io/<owner>/wechat-ai-dingtalk:latest docker compose up -d
set -euo pipefail
cd "$(dirname "$0")"

# 1. 同步上游源码（基础镜像的来源，上游更新后重跑本脚本即可）
if [ -d upstream/.git ]; then
    git -C upstream pull --ff-only || true
else
    git clone --depth 1 https://github.com/ChisBread/wechat-ai.git upstream
fi

# 1.5 应用 arm64 补丁：sqlcipher3-binary 无 aarch64 wheel，改用源码编译版
#     上游代码本身支持 pysqlcipher3/sqlcipher3 双驱动探测，无需改业务代码
if grep -q "sqlcipher3-binary" upstream/requirements.txt 2>/dev/null; then
    git -C upstream apply ../patches/arm64-sqlcipher.patch \
        || git -C upstream apply --3way ../patches/arm64-sqlcipher.patch
    echo "[patch] 已应用 arm64-sqlcipher.patch"
fi

# 1.7 纯读模式补丁：窗口视觉初始化循环加开关（WECHAT_AI_WINDOW_INIT=0 跳过）
#     RPA 写操作禁用时该循环只在登录等待期做高频截图（CPU 热点），消息读取走 DB，不依赖窗口
#     红线：此开关本身是补丁加的——补丁失败=开关静默失效=截图循环回归，必须硬门禁
if ! grep -q "WECHAT_AI_WINDOW_INIT" upstream/src/wechat_ai_bot/bot.py 2>/dev/null; then
    git -C upstream apply ../patches/window-init-gate.patch \
        || git -C upstream apply --3way ../patches/window-init-gate.patch \
        || { echo "[guard] window-init-gate 补丁应用失败（上游已变更）。WECHAT_AI_WINDOW_INIT 开关会静默失效，截图循环回归。请人工适配补丁后重跑"; exit 1; }
    echo "[patch] 已应用 window-init-gate.patch"
fi

# 2. 构建 arm64 基础镜像（首次约 20-40 分钟，有 Docker 层缓存后很快）
docker build -t wechat-ai-base:local upstream

# 3. 叠加插件层
docker build -t wechat-ai-dingtalk:latest .

# 4. 首次运行：生成 .env（随机凭据）和 config/config.yaml
if [ ! -f .env ]; then
    PASS=$(openssl rand -hex 12)
    TOKEN=$(openssl rand -hex 24)
    sed -e "s/__PASS__/$PASS/g" -e "s/__TOKEN__/$TOKEN/g" .env.example > .env
    echo "[init] .env 已生成（随机密码），webhook 在 config/config.yaml 里填"
fi
mkdir -p config/logs
[ -f config/config.yaml ] || cp config.example.yaml config/config.yaml

# 4.5 防呆：.env 凭据仍是占位符（如手工 cp .env.example .env 没替换）→ 拒绝启动，防鉴权形同虚设
if grep -q -e '__PASS__' -e '__TOKEN__' .env; then
    echo "[guard] .env 里还有 __PASS__/__TOKEN__ 占位符，拒绝启动。删掉 .env 重跑 build.sh 自动生成随机凭据，或手工填写"
    exit 1
fi

# 5. 启动
docker compose up -d
echo "[ok] 远程桌面: https://localhost:3101  管理台: http://localhost:8100/dashboard"
