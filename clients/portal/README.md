# Relay portal

React and Vite client for the communication agent. It runs independently from Tilt; the Vite development server proxies `/api/*` to the local FastAPI API so the browser can use a same-origin connection.

## Run locally

Start the API and Dapr services as described in the repository [README](../../README.md), then run:

```bash
npm install
npm run dev
```

Open the URL printed by Vite, usually `http://localhost:5173`. The proxy defaults to `http://localhost:8000`. Set `VITE_API_PROXY_TARGET` in `.env.local` to change it.

## API contract

The client uses these endpoints through the Vite proxy:

- `GET /health` — API connection indicator.
- `POST /chat` with `{ "sessionId": "...", "message": "..." }` — creates an API-owned task run, schedules a Dapr workflow, and returns `taskRunId` and `workflowId`.
- `GET /workflows/{workflowId}` — returns `{ "status": "pending|running|completed|failed", "reply": "...", "error": "..." }`.
- `GET /task-runs/{taskRunId}` and `/task-runs/{taskRunId}/events` — returns the application-owned task record and its append-only lifecycle events.
- Ticket creation and other ticket mutations require an `Idempotency-Key` request header. The portal generates a UUID for each new ticket submission.

Use the **Runner** selector in the chat composer to choose Dapr Workflow or the
PostgreSQL process manager. The process-manager request requires an
`Idempotency-Key` header, returns a `processId`, and can be inspected at
`GET /agent-processes/{processId}` and
`GET /agent-processes/{processId}/events`.

The chat and workflow endpoints are implemented by the API and Strands agent service. Conversation session IDs are kept in browser local storage. The UI reports API errors instead of showing simulated agent replies.
