# Architecture Overview

```mermaid
flowchart LR
  C[Customer / Restaurant / Rider] --> API[Fastify API]
  R[Live Dispatch Radar /] --> API
  API --> PG[(PostgreSQL 18)]
  API --> RD[(Redis 8 GEO / Streams / PubSub)]
  API --> AI[Gemini Tool Loop + Fallback]
  W[Worker Process] --> PG
  W --> RD
  W --> Q[BullMQ Assign & Timeout Queues]
  Q --> W
```

## Concurrency & Correctness Invariants

1. **No double assignment**: `orders -> riders` lock ordering across state transitions and offer acceptance, backed by `uq_offers_one_pending_per_order` partial unique index and `chk_rider_capacity` (`0 <= active_order_count <= capacity`).
2. **Fresh offer visibility**: Inside `processDispatch`, the `riders` row is locked `FOR UPDATE` first and pending-offer existence is queried in a subsequent statement so PostgreSQL `READ COMMITTED` evaluates against a fresh snapshot.
3. **Outbox reliability**: Transitioning an order to `READY` or expiring an offer writes to `dispatch_outbox` inside the same database transaction. The worker claims rows with `FOR UPDATE SKIP LOCKED` and enqueues idempotent BullMQ `jobId`s.
4. **Dual idempotency**:
   - `POST /api/orders`: locks `(user_id, idempotency_key)` with canonical SHA-256 request hash; concurrent duplicates receive `409`, completed matches replay stored response with `idempotent-replay: true`, mismatched payloads return `409`.
   - `POST /api/payments/webhook`: verifies raw bytes via `HMAC-SHA256` before body parsing, checks timestamp tolerance, and atomically inserts `event_id` into `processed_webhooks`.
5. **Stale-rider eviction**: `sweepOfflineRiders` uses a single Redis Lua script comparing `ZSCORE` against cutoff before deleting from `riders:heartbeat` and `riders:geo`, preventing a concurrent GPS ping from being overwritten by a slow sweeper.
6. **Fan-out efficiency**: `pubsub.ts` multiplexes all order and ops SSE connections over one `redisSub` connection, paired with Redis Stream `MAXLEN ~ 200` for `Last-Event-ID` gap recovery.

## Batching & Surge Logic

- **Batching (`batching.ts`)**: Allows up to 2 active orders per rider when pickup spread and route detour stay within `1.5 km` and `2.5 km` respectively. Idle riders are preferred under normal load (`+0.6 km` to `+1.0 km` penalty on busy riders); under surge (`>= 1.25x`), same-hub pickups get a `-0.4 km` affinity bonus.
- **Surge (`surge.ts`)**: Computed per `0.02°` grid cell (`waiting READY / max(1, free riders)`), cached in Redis with a 120s TTL, widening dispatch search radii from `[2,4,7,12] km` to `[3,6,10,15] km` at `>= 1.5x`.
- **Rate limiting (`ratelimit.ts`)**: Sliding-window Lua counter keyed per rider/user/IP depending on route scope so NAT bursts don't falsely throttle unrelated actors.
