FROM ghcr.io/astral-sh/uv:0.12.18 AS uv

FROM python:3.11-slim-bookworm AS runtime

ARG APP_UID=1000
ARG APP_GID=1000
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    PATH="/opt/venv/bin:${PATH}"
WORKDIR /app

RUN groupadd --non-unique --gid "${APP_GID}" app \
    && useradd --create-home --uid "${APP_UID}" --gid app app \
    && install -d -o app -g app /app/live/run /app/live/data
COPY pyproject.toml uv.lock ./
RUN --mount=type=bind,from=uv,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups
COPY common/ common/
COPY live/config_live.yaml live/config_live.yaml

FROM runtime AS kafka-client
RUN --mount=type=bind,from=uv,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups --group producer
COPY live/__init__.py live/producer.py live/

FROM kafka-client AS producer
USER app
CMD ["python", "live/producer.py", "live", "--config", "live/config_live.yaml", "--state", "live/run/last_stamp.txt", "--require-state"]

FROM kafka-client AS scorer
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=bind,from=uv,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups --group scorer
COPY batch/__init__.py batch/bootstrap_live.py batch/score_spark.py batch/
COPY live/init_local.py live/load_snapshot.py live/
COPY slice_red_sea/fetch_filter.py slice_red_sea/
COPY stream/ stream/
USER app
CMD ["python", "stream/scorer.py", "--config", "live/config_live.yaml", "--checkpoint", "live/run/checkpoint", "--history-cache", "live/run/history_cache", "--require-bootstrap"]

FROM node:24-bookworm-slim AS frontend
WORKDIR /build/dashboard
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard/ ./
RUN npm run build

FROM runtime AS web
RUN --mount=type=bind,from=uv,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups --group web
COPY serving/api.py serving/api.py
COPY slice_red_sea/score.py slice_red_sea/config.yaml slice_red_sea/
COPY --from=frontend /build/serving/static/ serving/static/
ENV RISK_CONFIG=/app/live/config_live.yaml \
    RISK_RUN=/app/live/run \
    RISK_DATA=/app/live/data \
    RISK_TRAFFIC=/app/live/data/portwatch_daily.parquet
USER app
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "serving.api:app", "--host", "0.0.0.0", "--port", "8000"]
