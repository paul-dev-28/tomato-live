# Tomato Live

Concurrency-safe food delivery dispatch and live tracking backend built with **Fastify**, **TypeScript**, **PostgreSQL 18**, **Redis 8**, **BullMQ**, and **Google Gemini** tool-calling support.

## Core Capabilities

- **Transactional order lifecycle & dual idempotency**: Strict state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` / `CANCELLED`) with `Idempotency-Key` request locking + canonical payload hashing on order creation and event-level dedupe on payment webhooks.
- **Hardened HMAC payment webhook**: Raw-body `HMAC-SHA256` verification (`X-Signature: t=...,v1=...`) with timestamp tolerance window, amount check, and constant-time comparison.
- **Low-latency spatial tracking**: Redis GEO (`riders:geo`) + heartbeat sorted set (`riders:heartbeat`) with atomic Lua 60s offline eviction and batched dirty-location flushes to PostgreSQL.
- **Async dispatch engine**: Transactional outbox (`dispatch_outbox`) relayed via `FOR UPDATE SKIP LOCKED` to BullMQ assign/timeout queues. Strict `orders -> riders` lock ordering, partial unique pending-offer index, DB capacity `CHECK` constraint, 30s timeout redispatch, route-detour 2-order batching, and cell-level surge multipliers.
- **Live SSE tracking & Radar**: Single-connection Redis Pub/Sub multiplexer + Redis Stream `Last-Event-ID` replay for `/api/orders/:id/track`, plus a zero-dependency Live Dispatch Radar dashboard served at `/`.
- **Grounded AI support**: `/api/support/ask` binds Gemini tool-calling strictly to the caller's authorized order across 4 read-only tools, validates status grounding post-generation, and falls back deterministically if the LLM is unavailable or ungrounded.
- **Ops & protection**: Redis Lua sliding-window rate limiting, Prometheus `/metrics`, DLQ inspection/retry (`/api/ops/dlq`), and OpenAPI/Scalar docs at `/docs`.

## Quick Start (Local)

```bash
docker compose -f docker-compose.dev.yml up -d
cp .env.example .env
npm ci
npx tsx src/db/migrate.ts
npm run typecheck && npm run build
npm test
```

Run API and worker in separate terminals:

```bash
node dist/server.js
node dist/worker.js
```

Open:
- Live Dispatch Radar: `http://127.0.0.1:3000/`
- API Docs (Scalar): `http://127.0.0.1:3000/docs`
- Health / Ready / Metrics: `/health`, `/ready`, `/metrics`

## Production Container Stack

```bash
docker compose up --build -d
```

## Load Simulator (`G2`)

```bash
RIDERS=100 ORDERS=200 DURATION_SEC=30 npm run simulate
```

### Benchmark Results (100 riders, 200 orders, 30s burst)

| Metric | Baseline | Final Clean Run |
| :--- | :--- | :--- |
| Orders placed / READY / delivered | 200 / 200 / 200 | **200 / 200 / 200** |
| Offers accepted / raced (`409`) | 200 / 177 | **200 / 0** |
| Double assignments (client / DB) | **0 / 0** | **0 / 0** |
| Batched orders (DB cumulative) | 193 | 0 |
| Max active surge multiplier | 1.0x | 1.0x |
| Order HTTP latency p50 / p95 / p99 | 13ms / 17ms / 36ms | 12ms / 18ms / 33ms |
| Dispatch `READY -> accept` p50 / p95 / p99 | 1639ms / 3702ms / 4361ms | **992ms / 1533ms / 1604ms** |
| Errors / false `429` | 0 / 0 | **0 / 0** |

Moving `pendingCheck` into a separate `READ COMMITTED` query after `SELECT ... FOR UPDATE` on `riders` eliminated multi-offer flooding (`177 -> 0` raced `409`s) and cut dispatch p99 by 63%. With 100 free riders handling 200 orders over 30s (peak observed cell ratio `0.06`), idle riders stayed plentiful so surge remained `1.0x` and batching stayed off.

## API Surface

| Method | Path | Role | Purpose |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/auth/register`, `/api/auth/login` | Public | Register/login and issue HS256 JWT |
| `GET` | `/api/auth/me` | Any | Current authenticated actor |
| `POST` | `/api/orders` | `CUSTOMER`, `ADMIN` | Create order (`Idempotency-Key` required) |
| `GET` | `/api/orders/:id` | Owner / `ADMIN` | Fetch order |
| `POST` | `/api/orders/:id/status` | Role-scoped | State-machine transition |
| `POST` | `/api/payments/webhook` | HMAC | Signed payment webhook |
| `POST` | `/api/riders/:id/location` | `RIDER`, `ADMIN` | GPS ping -> Redis GEO + live ETA |
| `GET` | `/api/riders/:id/offers` | `RIDER`, `ADMIN` | Pending dispatch offers |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `RIDER`, `ADMIN` | Atomic offer claim |
| `POST` | `/api/riders/:id/offers/:offerId/reject` | `RIDER`, `ADMIN` | Reject & redispatch |
| `GET` | `/api/orders/:id/track` | Owner / `ADMIN` | Live SSE stream (`Last-Event-ID` replay) |
| `POST` | `/api/support/ask` | Any | Grounded AI delay diagnosis |
| `GET` | `/api/ops/snapshot`, `/api/ops/stream` | Public (anonymized) | Radar data + SSE feed |
| `GET` | `/api/ops/delays`, `/api/ops/dlq` | `ADMIN` | Delay summary & failed BullMQ jobs |
| `POST` | `/api/ops/dlq/:queue/:jobId/retry` | `ADMIN` | Retry failed job |
