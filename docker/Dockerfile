FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY packages ./packages

ARG PACKAGE
ARG APP_MODULE
ARG APP_PORT
ARG APP_SOURCE
ARG DEBUG_PORT
ARG DEBUGPY_VERSION=1.8.22

RUN uv sync --frozen --no-dev --package "${PACKAGE}"
RUN uv pip install --python /app/.venv/bin/python "debugpy==${DEBUGPY_VERSION}"

ENV PATH="/app/.venv/bin:${PATH}"
ENV APP_MODULE="${APP_MODULE}"
ENV APP_PORT="${APP_PORT}"
ENV APP_SOURCE="${APP_SOURCE}"
ENV DEBUG_PORT="${DEBUG_PORT}"

EXPOSE ${APP_PORT} ${DEBUG_PORT}

CMD ["sh", "-c", "exec python -Xfrozen_modules=off -m debugpy --listen 0.0.0.0:${DEBUG_PORT} --configure-subProcess true -m uvicorn ${APP_MODULE} --host 0.0.0.0 --port ${APP_PORT} --reload --reload-dir ${APP_SOURCE} --reload-dir /app/packages/domain/src --reload-dir /app/packages/strands-integration/src --reload-dir /app/packages/strands-dapr/src --reload-dir /app/packages/strands-governance/src --reload-dir /app/packages/strands-postgres/src --reload-dir /app/packages/telemetry/src"]
