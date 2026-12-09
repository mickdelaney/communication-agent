# API

FastAPI service for the communication-agent workspace.

From the workspace root, install dependencies with `uv sync --all-packages`
and start the service with `uv run --package api api`.

The service listens on port 8000 by default. Set `PORT` to override it.
`GET /health` returns `{"status": "healthy"}`.
