# Tomato Live

Concurrency-safe food delivery dispatch and live tracking backend built with **Fastify**, **TypeScript**, **PostgreSQL 18**, **Redis 8**, **BullMQ**, and **Google Gemini** tool-calling support.

## Live Deployment

- **Live Dispatch Radar & API:** `https://13.205.17.128`
- **OpenAPI / Scalar Docs:** `https://13.205.17.128/docs`
- **Health / Readiness / Metrics:** `/health`, `/ready`, `/metrics`
- **Infrastructure:** AWS EC2 (`t4g.small`), Docker Compose (`api`, `worker`, `postgres`, `redis`), and **Caddy** reverse proxy handling HTTPS termination and unbuffered SSE streaming.

## Core Capabilities

- **Transactional order lifecycle & dual idempotency**: Strict state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` / `CANCELLED`) with `Idempotency-Key` request locking + canonical payload hashing on order creation and event-level dedupe on payment webhooks.
- **Hardened HMAC payment webhook**: Raw-body `HMAC-SHA256` verification (`X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`) with timestamp tolerance window, amount check, and constant-time comparison.
- **Low-latency spatial tracking**: Redis GEO (`riders:geo`) + heartbeat sorted set (`riders:heartbeat`) with atomic Lua 60s offline eviction and batched dirty-location flushes to PostgreSQL.
- **Async dispatch engine**: Transactional outbox (`dispatch_outbox`) relayed via `FOR UPDATE SKIP LOCKED` to BullMQ assign/timeout queues. Strict `orders -> riders` lock ordering, partial unique pending-offer index, DB capacity `CHECK` constraint, 30s timeout redispatch, route-detour 2-order batching, and cell-level surge multipliers.
- **Live SSE tracking & Radar**: Single-connection Redis Pub/Sub multiplexer + Redis Stream `Last-Event-ID` replay for `/api/orders/:id/track`, plus a zero-dependency Live Dispatch Radar dashboard served at `/`.
- **Grounded AI support**: `/api/support/ask` binds Gemini tool-calling strictly to the caller's authorized order across 4 read-only tools, classifies delay reasons for ops, validates status grounding post-generation, and falls back deterministically if the LLM is unavailable or ungrounded.
- **Ops & protection**: Redis Lua sliding-window rate limiting, Prometheus `/metrics`, DLQ inspection/retry (`/api/ops/dlq`), and OpenAPI/Scalar docs at `/docs`.

## Feature Status

| ID | Requirement | Status |
| :--- | :--- | :--- |
| M1 | Auth & RBAC (`customer`, `restaurant`, `rider`, `admin` JWT), validation, consistent error format | Done |
| M2 | Order state machine & idempotent order creation | Done |
| M3 | High-frequency Redis GEO rider locations & 60s offline sweep | Done |
| M4 | Async BullMQ dispatch, 30s timeout redispatch, race-safe locking & capacity checks | Done |
| M5 | Live SSE order tracking with dynamic ETA updates | Done |
| M6 | Signed, idempotent payment webhook (accept only after payment succeeds) | Done |
| M7 | Tool-grounded AI support (`POST /api/support/ask`) & ops delay classification | Done |
| G1 | Integration tests for concurrent dispatch races | Done |
| G2 | Load simulator (`npm run simulate`) | Done |
| Bonus | 2-order route batching, surge-aware assignment, Redis Lua rate limiting | Done |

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
cp .env.example .env
docker compose up --build -d
```

### Environment Variables (`.env.example`)

Copy `.env.example` to `.env` and populate secrets locally/on the server (never commit `.env`):

| Variable | Purpose |
| :--- | :--- |
| `PAYMENT_WEBHOOK_SECRET` | Shared secret for HMAC webhook verification (`whsec_aiopen_r2_test` on the live eval deployment) |
| `ENABLE_EVAL_HOOKS` | Enables `POST /api/eval/actors` on the eval deployment |
| `GEMINI_API_KEY` | Google Gemini API key powering tool-grounded `/api/support/ask` (falls back deterministically if unset) |
| `TARGET_URL` | Target base URL used by `npm run simulate` |
| `CENTER_LAT` / `CENTER_LNG` | Optional coordinate center for `npm run simulate` (defaults: `22.5726`, `88.3639`) |

## Test Logins & Actor Provisioning

No hardcoded production credentials are committed. Automated evaluation and manual testing provision fresh JWT-authenticated actors directly:

1. **Automated eval hook (`POST /api/eval/actors`, enabled via env flag on live deployment):**
   ```json
   { "riders": 100, "restaurants": 5, "customers": 10, "near": { "lat": 22.5726, "lng": 88.3639 }, "rider_capacity": 2 }
   ```
   Returns:
   ```json
   {
     "riders": [{ "id": "...", "token": "...", "capacity": 2 }],
     "restaurants": [{ "id": "...", "token": "..." }],
     "customers": [{ "id": "...", "token": "..." }]
   }
   ```
2. **Self-service auth (`POST /api/auth/register` & `POST /api/auth/login`):** Register any `CUSTOMER`, `RESTAURANT`, `RIDER`, or `ADMIN` account and use the returned HS256 JWT as `Authorization: Bearer <token>`.

## Load Simulator (`G2`)

Local burst:
```bash
RIDERS=100 ORDERS=200 DURATION_SEC=30 npm run simulate
```

Live HTTPS run:
```bash
PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test \
TARGET_URL="[https://13.205.17.128](https://13.205.17.128)" \
RIDERS=100 ORDERS=300 DURATION_SEC=120 \
npm run simulate
```

### Local Benchmark Results (100 riders, 200 orders, 30s burst)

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

### Live AWS EC2 HTTPS Benchmark (100 riders, 300 orders, 120s)

| Metric | Value |
| :--- | :--- |
| Target | `https://13.205.17.128` |
| Workload | 100 riders, 300 orders (146.7s) |
| Orders placed / READY | **300 / 300** |
| Offers accepted / raced (`409`) | **300 / 0** |
| Orders delivered | 293 |
| Double assignments (client / DB) | **0 / 0** |
| Batched orders (DB cumulative) | 0 |
| Max active surge multiplier | 1x |
| Order HTTP latency p50 / p95 / p99 | 93ms / 2948ms / 5755ms |
| Dispatch `READY -> accept` p50 / p95 / p99 | 1075ms / 18240ms / 23788ms |
| Errors / 429 rate-limited | **0 / 0** |

All 300 orders were placed, marked `READY`, and accepted over public HTTPS with zero double assignments, zero raced `409`s, zero errors, and zero rate limits; tail latency reflects single-node `t4g.small` burst queuing, and the remaining 7 orders were still in flight when the 146.7s window closed.

## API Surface

| Method | Path | Role | Purpose |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/auth/register`, `/api/auth/login` | Public | Register/login and issue HS256 JWT |
| `GET` | `/api/auth/me` | Any | Current authenticated actor |
| `POST` | `/api/eval/actors` | Eval flag | Provision riders/restaurants/customers with tokens |
| `POST` | `/api/orders` | `CUSTOMER`, `ADMIN` | Create order (`Idempotency-Key` required; returns `id`, `status`, `total`) |
| `GET` | `/api/orders/:id` | Owner / `ADMIN` | Fetch order (`id`, `status`, `total`) |
| `POST` | `/api/orders/:id/status` | Role-scoped | State-machine transition |
| `POST` | `/api/payments/webhook` | HMAC | Signed payment webhook (`X-Signature: t=...,v1=...`) |
| `POST` | `/api/riders/:id/location` | `RIDER`, `ADMIN` | GPS ping -> Redis GEO + live ETA |
| `GET` | `/api/riders/:id/offers` | `RIDER`, `ADMIN` | Pending offers (`{"offers":[{"offer_id","order_id"}]}`) |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `RIDER`, `ADMIN` | Atomic offer claim |
| `POST` | `/api/riders/:id/offers/:offerId/reject` | `RIDER`, `ADMIN` | Reject & redispatch |
| `GET` | `/api/orders/:id/track` | Owner / `ADMIN` | Live SSE stream (`Last-Event-ID` replay) |
| `POST` | `/api/support/ask` | Any | Grounded AI delay diagnosis & ops classification |
| `GET` | `/api/ops/snapshot`, `/api/ops/stream` | Public (anonymized) | Radar data + SSE feed |
| `GET` | `/api/ops/delays`, `/api/ops/dlq` | `ADMIN` | Delay summary & failed BullMQ jobs |
| `POST` | `/api/ops/dlq/:queue/:jobId/retry` | `ADMIN` | Retry failed job |

## Architecture

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the system diagram, PostgreSQL data model, locking/timeout guarantees, spatial scaling notes, and engineering trade-offs.

## AI Usage Log

- **Gemini API (runtime feature):** Integrated in `/api/support/ask` with 4 read-only order tools, strict post-generation status grounding validation, and deterministic fallback when ungrounded or unavailable.
- **Coding & debugging assistant:** Used during development to troubleshoot Docker Compose/Caddy HTTPS deployment on EC2, verify webhook signature and simulator mismatches, iterate on UI layouts (tested an external Leaflet map view, then reverted to the zero-dependency Dispatch Radar for clean deployment without third-party tile keys), and review `README.md` / `ARCHITECTURE.md` against the submission checklist. All concurrency guarantees, SQL locking, Redis Lua scripts, tests, and live benchmarks were reviewed and executed directly.
