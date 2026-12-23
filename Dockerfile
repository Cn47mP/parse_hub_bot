FROM python:3.12-slim AS build

COPY --from=ghcr.io/astral-sh/uv:0.10.11 /uv /uvx /bin/

WORKDIR /app

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY pyproject.toml uv.lock ./

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc python3-dev \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --no-install-project --frozen --no-dev

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev

FROM python:3.12-slim AS runtime

# deno 是 yt-dlp 的 JS runtime 依赖。DENO_VERSION 可选钉版
# （形如 v2.x.y，构建时 --build-arg 传入）；默认不钉——仓库里没有
# 实测过的版本号，不编一个没测过的（批次 F）。
ARG DENO_VERSION=
ENV DENO_INSTALL="/usr/local/deno"
RUN apt-get update && apt-get install -y --no-install-recommends \
        libglib2.0-0 \
        libjemalloc2 \
        ffmpeg \
        media-types \
        curl unzip ca-certificates \
    && curl -fsSL https://deno.land/install.sh | sh -s -- $DENO_VERSION \
    && rm -rf /var/lib/apt/lists/*
ENV PATH="/app/.venv/bin:$DENO_INSTALL/bin:$PATH"
ENV LD_PRELOAD=libjemalloc.so.2

WORKDIR /app
COPY --from=build /app /app

# 非 root 运行（生产是 systemd 裸跑，Docker 仅自部署；命名卷首次
# 挂载会继承镜像内目录属主，bind mount 需宿主机目录可写）
RUN useradd --create-home --uid 10001 app \
    && mkdir -p /app/data /app/logs /app/downloads \
    && chown -R app:app /app
USER app


CMD ["python", "bot.py"]
