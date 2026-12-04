# 在上游 wechat-ai 镜像上叠加钉钉推送插件（一层薄叠加）
# 本地构建：FROM wechat-ai-base:local（由 build.sh 先行构建）
# CI 构建：--build-arg BASE_IMAGE=ghcr.io/<owner>/wechat-ai-base:arm64
ARG BASE_IMAGE=wechat-ai-base:local
FROM ${BASE_IMAGE}

COPY pyproject.toml /tmp/plugins-src/pyproject.toml
COPY src/ /tmp/plugins-src/src/
RUN /opt/venv-bot/bin/pip install --no-deps /tmp/plugins-src && \
    rm -rf /tmp/plugins-src
