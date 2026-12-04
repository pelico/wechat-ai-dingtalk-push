#!/usr/bin/env bash
# 调试工作流：改插件代码后，只重启 bot 进程，微信保持在线不动。
# 原理：把挂载的源码复制到容器 /tmp 安装（pip 需要写构建产物，不能直接装 ro 挂载），
#       然后杀掉 bot 进程，start-bot.sh 的循环会在 10 秒内自动拉起新代码。
set -euo pipefail
cd "$(dirname "$0")"

docker exec wechat-ai-dingtalk bash -c '
    rm -rf /tmp/pi-src && cp -r /plugins-src /tmp/pi-src && \
    /opt/venv-bot/bin/pip install --no-deps /tmp/pi-src && \
    rm -rf /tmp/pi-src'

docker exec wechat-ai-dingtalk bash -c 'pkill -f "wechat_ai_bot.bot" || true'

echo "[ok] bot 正在用新代码重启（约 10 秒），微信保持在线"
echo "     验证: docker logs wechat-ai-dingtalk --tail 40 | grep 插件"
