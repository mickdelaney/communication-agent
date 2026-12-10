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
- `POST /chat` with `{ "sessionId": "...", "message": "..." }` — starts an agent workflow and returns `{ "workflowId": "...", "sessionId": "..." }`.
- `GET /workflows/{workflowId}` — returns `{ "status": "pending|running|completed|failed", "reply": "...", "error": "..." }`.

The chat and workflow endpoints are implemented by the API and Strands agent service. Conversation session IDs are kept in browser local storage. The UI reports API errors instead of showing simulated agent replies.
