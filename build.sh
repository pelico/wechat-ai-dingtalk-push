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

# 5. 启动
docker compose up -d
echo "[ok] 远程桌面: https://localhost:3101  管理台: http://localhost:8100/dashboard"
