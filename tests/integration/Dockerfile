FROM python:3.15-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY packages ./packages
COPY tests/integration ./tests/integration

RUN uv sync --frozen --no-dev --package api

ENV PYTHONPATH="/app/packages/api/src"

CMD ["/app/.venv/bin/python", "/app/tests/integration/process_worker.py"]
