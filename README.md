# Mock Calling Platform

An async REST + WebSocket service that simulates a calling platform. Calls are
initiated over REST, progress automatically through a randomized state machine

```
queued ──► ringing ──► answered ────► completed
                  └──► unanswered ──► completed
```

and broadcast every transition in real time over WebSocket. Live state is held
in Redis, periodically persisted to PostgreSQL, and a background Celery worker
uploads a mock recording to an S3-compatible bucket (MinIO) when a call
completes. Everything runs under Docker Compose.

## Stack

| Concern            | Choice                                             |
| ------------------ | -------------------------------------------------- |
| API                | FastAPI (async I/O) + Uvicorn                      |
| Live call state    | Redis (hashes + pub/sub + Lua rate limiting)       |
| Durable storage    | PostgreSQL 16, SQLAlchemy 2 (asyncpg), Alembic     |
| Background jobs    | Celery 5 (Redis broker), separate worker container |
| Object storage     | MinIO (S3 API) via boto3                           |
| Containerization   | Docker Compose (api, worker, postgres, redis, minio) |

## Quick start

```bash
docker compose up --build
```

Wait for the api container to report healthy, then:

```bash
# Create a call
curl -s -X POST http://localhost:8000/calls \
  -H "Authorization: Bearer test-api-key-123" \
  -H "Content-Type: application/json" \
  -d '{"from": "+15550100", "to": "+15550199", "metadata": {"campaign": "demo"}}'
```

```json
{
  "call_id": "8b0a…",
  "state": "queued",
  "websocket_url": "ws://localhost:8000/ws/calls/8b0a…"
}
```

```bash
# Watch state transitions live (browsers can pass the key as a query param)
npx wscat -c "ws://localhost:8000/ws/calls/<CALL_ID>?api_key=test-api-key-123"

# Fetch current state (falls back to PostgreSQL after Redis TTL expiry)
curl -s http://localhost:8000/calls/<CALL_ID> \
  -H "Authorization: Bearer test-api-key-123"

# Metrics
curl -s http://localhost:8000/metrics \
  -H "Authorization: Bearer test-api-key-123"
```

Or run the end-to-end demo client (needs `pip install httpx websockets`):

```bash
python scripts/demo.py
```

Interactive API docs: http://localhost:8000/docs · MinIO console:
http://localhost:9001 (minioadmin / minioadmin).

## API overview

All endpoints require `Authorization: Bearer <api_key>`. Seeded keys:
`test-api-key-123`, `test-api-key-456` (configurable via `API_KEYS`).

| Method | Path              | Description                                             |
| ------ | ----------------- | ------------------------------------------------------- |
| POST   | `/calls`          | Initiate a call (`from`, `to`, optional `metadata`). Returns `call_id` + `websocket_url`. `429 {"error": "rate limit exceeded"}` on limit violations. |
| GET    | `/calls/{id}`     | Current state, full event history, `recording_url` once uploaded. |
| GET    | `/metrics`        | `total_calls`, `active_calls`, `calls_per_second`, `completed_uploads`. |
| WS     | `/ws/calls/{id}`  | Sends a `snapshot` message on connect, then one `event` message per state transition, ending with the `recording_url` event. |

WebSocket auth: `Authorization: Bearer …` header **or** `?api_key=…` query
param (browsers cannot set WebSocket headers).

## Rate limiting

Both limits are enforced **per API key**, atomically, in a single Redis Lua
script so concurrent requests cannot race past a limit:

* **Concurrent calls** — max 3 active (non-completed) calls (`MAX_CONCURRENT_CALLS`).
* **CPS** — max 2 new calls per second, fixed 1-second window (`MAX_CALLS_PER_SECOND`).

Violations return HTTP 429 with the spec-mandated body
`{"error": "rate limit exceeded"}`. Slots are released the moment a call
reaches `completed`.

## Architecture notes

* **Redis is the source of truth for live calls.** Each call is a hash
  (`call:{id}`) plus an event list (`call:{id}:events`). A background
  persistence loop drains a `dirty_calls` set every
  `PERSIST_INTERVAL_SECONDS` (default 10) and upserts into PostgreSQL —
  so the database converges without sitting on the request hot path.
  Completed calls get a 1-hour Redis TTL; `GET /calls/{id}` transparently
  falls back to PostgreSQL afterwards.
* **State transitions are driven by asyncio tasks** inside the API process:
  each call sleeps randomized intervals between transitions and has a 70%
  chance of being answered. Every transition is published on a Redis pub/sub
  channel (`calls:{id}`); the WebSocket handler subscribes and relays. Using
  pub/sub (rather than in-process fan-out) means WebSocket clients can be
  served by any API replica.
* **Recording upload is fully async.** Reaching `completed` enqueues a Celery
  task; the worker container uploads `assets/mock_recording.mp3` to the
  `recordings` bucket in MinIO, writes the URL to PostgreSQL and Redis, bumps
  the upload metric, and publishes a final WebSocket event. Retries with
  exponential backoff are enabled. The API never blocks on the upload.
* **API keys** live in PostgreSQL (seeded from `API_KEYS` on startup) and are
  cached in a Redis set, keeping per-request auth to one Redis op.

## Project layout

```
app/
  main.py           FastAPI app, lifespan (seeding + persistence loop)
  config.py         Settings (env-driven)
  auth.py           Bearer API-key auth (REST + WebSocket)
  rate_limiter.py   Atomic Lua-based concurrent + CPS limits
  call_engine.py    Call creation + randomized lifecycle state machine
  ws.py             WebSocket endpoint (Redis pub/sub relay)
  persistence.py    Periodic Redis -> PostgreSQL flush
  keys.py           Redis key naming conventions
  db.py, models.py, schemas.py, routes/calls.py
worker/
  celery_app.py     Celery instance (Redis broker)
  tasks.py          Recording upload job (MinIO + DB + pub/sub notify)
migrations/         Alembic migration (api_keys, calls)
assets/             mock_recording.mp3
scripts/demo.py     End-to-end demo client
tests/              Unit tests (fakeredis; no services needed)
```

## Configuration

All knobs are environment variables (see `.env.example`): connection URLs,
rate limits, persistence interval, API keys, S3 credentials/bucket, and the
advertised WebSocket base URL.

## Known trade-offs

Deliberate simplifications, and what production hardening would look like:

* **Lifecycle tasks are in-process.** State transitions are driven by asyncio
  tasks inside the API. If the API restarts mid-call, in-flight calls stall in
  their last state and their concurrency slots leak until manually cleared.
  Production fix: drive transitions from durable delayed jobs (Celery ETA
  tasks or Redis sorted-set timers) plus a reaper that expires stale active
  calls on startup.
* **CPS uses a fixed 1-second window.** Up to 2× the limit can pass across a
  window boundary (2 calls at :59.9 + 2 at :00.1). A sliding-window or
  token-bucket variant in the same Lua script would close this; the fixed
  window was chosen for simplicity and O(1) memory.
* **Persistence is eventually consistent by design.** PostgreSQL lags Redis
  by up to `PERSIST_INTERVAL_SECONDS`; a crash inside that window loses the
  latest transitions (never the call itself, which is written on creation).
  Acceptable for call telemetry; billing-grade data would need write-through
  or a WAL-style event log.
* **API keys are plaintext rows.** Real systems would store hashes, support
  rotation, and scope permissions per key.

## Running tests

```bash
pip install -r requirements-dev.txt
pytest
```

Tests cover the rate limiter (concurrency, CPS, per-key isolation, slot
release) and the call engine (initial state, full lifecycle to `completed`,
slot cleanup) against an in-memory fakeredis — no containers required.

## Trying the rate limits

```bash
# Fire 5 requests at once: with CPS=2 you'll see 429s
for i in 1 2 3 4 5; do
  curl -s -X POST http://localhost:8000/calls \
    -H "Authorization: Bearer test-api-key-123" \
    -H "Content-Type: application/json" \
    -d '{"from": "+1", "to": "+2"}' & done; wait
```
