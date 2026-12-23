# Tomato Live — Frozen Decisions (Locked 2026-12-21)

## Deadlines & Rules
- Submission closes: Sun 27 Dec 2026, 11:59 PM IST (links lock on submit)
- Live URL uptime required through: 31 Jan 2027 (works in incognito)
- Repo: Public GitHub created after 21 Dec 2026, 12:00 AM; commits across 5+ days; zero secrets in git history
- Mandatory docs: README.md (setup, .env.example, test logins, feature status, AI usage log) + ARCHITECTURE.md (diagram, data model, trade-offs)

## Locked Tech Stack
- Runtime: Node.js 26 LTS (ESM / NodeNext)
- API: Fastify v5 + Pino JSON logs + Zod 4 + @fastify/swagger + Scalar OpenAPI at /docs
- DB: PostgreSQL 18 + Drizzle ORM (0.45.x stable) + raw parameterized SQL for atomic claims
- Geo/Heartbeats/PubSub/Rate Limit: Redis 8.6+ via ioredis
- Queue: BullMQ 6 on Redis + Postgres Transactional Outbox (never dispatch inside HTTP request)
- AI Support (M7): Gemini Flash-Lite free tier via strict tool calls + deterministic fallback synthesizer
- Tests/CI: Vitest + Supertest + Docker Compose on GitHub Actions + scripts/simulator.ts (G2)
- UI: API-first (Days 1-5); thin static dark-mode Live Dispatch Radar served at / from /public (Day 6)

## Exact Required Contract & Test Hooks (DO NOT RENAME)
- POST /api/orders (Idempotency-Key header; JSON includes id, status, total)
- POST /api/orders/:id/status
- GET  /api/orders/:id (includes id, status, total)
- GET  /api/orders/:id/track (SSE, initial snapshot + Last-Event-ID + 15s keepalive)
- POST /api/riders/:id/location (5s pings; silent >60s -> offline)
- GET  /api/riders/:id/offers -> {"offers": [{"offer_id", "order_id"}]}
- POST /api/riders/:id/offers/:offerId/accept
- POST /api/payments/webhook
  - Body: {"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}
  - Header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
  - Secret stored in env PAYMENT_WEBHOOK_SECRET (set to the brief's eval test secret on deployment)
  - Verify via crypto.timingSafeEqual on raw body bytes + replay timestamp window
- POST /api/eval/actors (gated by ENABLE_EVAL_HOOKS=true)
- POST /api/support/ask (grounded tool calls + ops delay classification)
- GET  /docs (OpenAPI interactive docs)

## Hard DB & Concurrency Invariants
- Money stored as integer minor units (never floats)
- payment_status decoupled from fulfillment status (PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED; plus CANCELLED)
- riders: CHECK (active_order_count >= 0 AND active_order_count <= capacity)
- dispatch_offers: partial UNIQUE (order_id) WHERE status = 'PENDING'
- idempotency_keys: UNIQUE (user_id, idempotency_key) + request_hash
- processed_webhooks: PRIMARY KEY (event_id)
- orders: monotonic dispatch_version INT NOT NULL DEFAULT 0
- Deterministic lock order on accept: 1) dispatch_offers -> 2) orders -> 3) riders

## Process Topology (Single docker-compose.yml)
- caddy (only public ports: 80/443; flush_interval -1 for SSE)
- api (Fastify v5: REST + SSE + /docs + /metrics + static /)
- worker (outbox relay, dispatch consumer, 30s timeout consumer, 3s heartbeat sweeper, 10s cold DB flush)
- postgres 18 (internal network only, named volume)
- redis 8.6+ (internal network only, appendonly yes, maxmemory-policy noeviction)

## Bonus Targets (+30 pts)
1. 2-order route batching (detour cap + dual ETA/SSE updates)
2. Surge-aware assignment (cell waiting_orders / free_riders ratio, SLA priority, dynamic radius)
3. Layered rate limiting (per-user / per-rider Lua sliding window; never single-IP block 100-rider eval bursts)
