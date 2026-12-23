# Tomato Live — Order Dispatch & Live Tracking Backend

Backend order dispatch, high-frequency rider location ingestion, concurrency-safe assignment, real-time SSE tracking with dynamic ETA, hardened payment webhooks, and grounded AI support.

## Stack
- **Runtime:** Node.js 26 LTS + TypeScript (ESM)
- **API & Docs:** Fastify v5, Zod 4, OpenAPI + Scalar at `/docs`
- **Database:** PostgreSQL 18 + Drizzle ORM + raw parameterized SQL for atomic dispatch claims
- **Geo, Heartbeats, Pub/Sub & Rate Limits:** Redis 8.6+ (`ioredis`)
- **Async Queue:** BullMQ 6 + Postgres Transactional Outbox
- **AI Support:** Gemini Flash-Lite free tier via strict tool calls + deterministic fallback
- **Testing:** Vitest + Supertest + G2 Load Simulator (`scripts/simulator.ts`)
- **Reverse Proxy:** Caddy 2 (auto HTTPS, unbuffered SSE)

## Local Setup
1. Copy env template and fill local secrets:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL 18 and Redis 8.6+:
   ```bash
   docker compose -f docker-compose.dev.yml up -d
   ```
3. Install dependencies and run migrations (added Day 1/2):
   ```bash
   npm install
   npm run dev
   npm run dev:worker
   ```

## Test Logins
To be seeded and documented with Day 2 auth implementation. Eval harness also spawns isolated actors via `POST /api/eval/actors` when `ENABLE_EVAL_HOOKS=true`.

## Feature Status
| Area | Requirement | Status |
| :--- | :--- | :--- |
| M1 | JWT Auth, 4-role RBAC, validation, unified error format | Planned |
| M2 | Order state machine, cancellation rules, `Idempotency-Key` | Planned |
| M3 | Redis GEO location store + 60s offline detection | Planned |
| M4 | Async outbox dispatch worker + 30s lease timeout + atomic accept | Planned |
| M5 | SSE tracking (`/api/orders/:id/track`) + dynamic ETA | Planned |
| M6 | Signed HMAC-SHA256 payment webhook + replay protection | Planned |
| M7 | Grounded tool-call AI support (`/api/support/ask`) + delay classifier | Planned |
| G1 | Dispatch race integration tests | Planned |
| G2 | 200/300-order, 100-rider load simulator | Planned |
| Bonus | 2-order batching, surge-aware assignment, layered rate limiting | Planned |

## AI Usage Log
| Date (IST) | Tool / Model | Purpose | Verification |
| :--- | :--- | :--- | :--- |
| 2026-12-21 | Gemini | Brief teardown, concurrency invariants, stack comparison, repo scaffold & architecture docs | Verified all required routes, webhook header format, and Docker config locally |
