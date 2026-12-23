# Architecture — Tomato Live

## System Overview
```mermaid
flowchart LR
    Client["Customers / Riders / Restaurants / Eval"] --> Caddy["Caddy 2 (TLS + flush_interval -1)"]
    Caddy --> API["Fastify v5 API (REST + SSE + /docs)"]
    API --> PG[("PostgreSQL 18\n(Source of Truth)")]
    API --> Redis[("Redis 8.6+\n(GEO, Heartbeats, Pub/Sub, RL)")]
    PG --> Outbox["Worker: Outbox Relay\n(FOR UPDATE SKIP LOCKED)"]
    Outbox --> BullMQ["BullMQ 6 Queues\n(dispatch + 30s timeout)"]
    BullMQ --> Dispatch["Worker: Dispatch & Timeout Consumers"]
    Dispatch --> PG
    Dispatch --> Redis
    Redis -->|"Pub/Sub"| API
    Sweeper["Worker: 3s Heartbeat Sweeper & 10s Cold Flush"] --> Redis
    Sweeper --> PG
```

## Core Concurrency Invariants
1. **No synchronous dispatch:** `ACCEPTED -> READY` writes the status update and a `dispatch_outbox` row inside one ACID transaction.
2. **At most one live offer per order:** Partial unique index `UNIQUE (order_id) WHERE status = 'PENDING'` on `dispatch_offers`.
3. **Never exceed rider capacity:** DB check constraint `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` on `riders`.
4. **Deterministic lock ordering (deadlock prevention):** Atomic accept locks rows in strict order: `dispatch_offers` (`status='PENDING' AND expires_at > NOW()`) -> `orders` (`status='READY' AND rider_id IS NULL`) -> `riders` (`is_online=true AND active_order_count < capacity`).
5. **Dual idempotency:** `idempotency_keys` UNIQUE `(user_id, idempotency_key)` + `request_hash`; `processed_webhooks` PK `event_id` + `timingSafeEqual` HMAC-SHA256 on raw bytes + timestamp window.

## Redis Keyspace
| Key | Type | Purpose |
| :--- | :--- | :--- |
| `riders:geo` | Sorted Set (GEO) | Online riders (`GEOADD` / `GEOSEARCH`) |
| `riders:heartbeat` | Sorted Set | Score = `last_seen_ms`; sweeper drops `< now - 60000` |
| `rider:meta:{id}` | Hash | Latest position, EMA speed, capacity, active orders |
| `surge:cell:{geohash}` | Hash | Rolling demand/supply pressure for surge factor |
| `rl:{scope}:{id}` | ZSET / String | Lua sliding-window rate limits |
| `track:order:{id}` | Pub/Sub + Stream | Live SSE fan-out and `Last-Event-ID` replay |

## Location Scaling Math
- **Target load (50k orders/day):** Peak ~7,500 orders/hr (~3,750–5,000 online riders). At 1 ping/5s = ~1,000 writes/sec.
- **Strategy:** Hot writes hit Redis RAM (`GEOADD` + `ZADD`), cold state flushes in batches to PostgreSQL every 10s. Zero row-bloat/WAL thrashing on every GPS ping.
- **10x city growth roadmap:** Shard Redis geo keys by city/H3 cell, ingest via Redis Streams/Kafka, store breadcrumbs in TimescaleDB/ClickHouse.

## Key Trade-offs
- **PostgreSQL + Redis vs. MongoDB-only:** Harder relational modeling upfront, vastly stronger concurrency guarantees (`CHECK`, partial unique indexes, `FOR UPDATE SKIP LOCKED`).
- **SSE vs. WebSockets:** Unidirectional updates match live tracking naturally, traverse HTTP/2 proxies effortlessly, and support `Last-Event-ID` reconnects cleanly.
- **Single-VM Docker Compose vs. managed microservices:** Sub-ms localhost DB/Redis RTT, zero cold starts, zero NAT/ALB fees, predictable uptime past 31 Jan 2027.
