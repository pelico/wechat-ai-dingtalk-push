# 在上游 wechat-ai 镜像上叠加钉钉推送插件（一层薄叠加）
# 本地构建：FROM wechat-ai-base:local（由 build.sh 先行构建）
# CI 构建：--build-arg BASE_IMAGE=ghcr.io/<owner>/wechat-ai-base:arm64
ARG BASE_IMAGE=wechat-ai-base:local
FROM ${BASE_IMAGE}

COPY pyproject.toml /tmp/plugins-src/pyproject.toml
COPY src/ /tmp/plugins-src/src/
RUN /opt/venv-bot/bin/pip install --no-deps /tmp/plugins-src && \
    rm -rf /tmp/plugins-src

# 框架补丁（patches/ 与 upstream/ 本地副本同步维护；upstream/ 被 gitignore，
# CI 构建时依赖 patches/ 里的跟踪副本）：
# session-username——私聊 self 消息缺会话归属，消息表反查 Name2Id 得到对方 wxid，
# 供 dingtalk-push-plugin 把我方消息归入同一场会话（详见 plugin.py chat_id 逻辑）
COPY patches/framework-session-username/linux_database_service.py /app/src/wechat_ai_bot/services/core/linux_database_service.py
COPY patches/framework-session-username/message_factory_service.py /app/src/wechat_ai_bot/services/core/message_factory_service.py
