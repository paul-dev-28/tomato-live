# Tomato Live — Architecture

## System Diagram

```mermaid
flowchart LR
  Client[Clients / Eval Harness / Browser] -->|HTTPS| Caddy[Caddy Reverse Proxy<br/>TLS + flush_interval -1]
  Caddy --> API[Fastify API<br/>REST + OpenAPI + SSE + Dispatch Radar]
  API -->|SQL / ACID Tx| PG[(PostgreSQL 18)]
  API -->|GEO / Heartbeats / PubSub / Rate Limit| Redis[(Redis 8)]
  API -->|POST /api/support/ask| Gemini[Google Gemini API<br/>4 Read-Only Tools]
  Worker[BullMQ Dispatch Worker] -->|Outbox Poll + Offer Timeouts| PG
  Worker -->|Assign / Timeout Queues + GEO + Surge| Redis
  API <-->|Pub/Sub & Redis Streams| Redis
```

## Components & Request Flow

1. **Caddy (Edge Proxy):** Terminates Let's Encrypt HTTPS for `13.205.17.128` using `default_sni` (so clients connecting by raw IP negotiate TLS cleanly) and proxies to `127.0.0.1:3000` with `flush_interval -1` for unbuffered SSE streams.
2. **Fastify API:** Serves JWT-protected REST routes, OpenAPI/Scalar docs at `/docs`, raw-body HMAC-SHA256 payment webhook ingestion, SSE tracking (`/api/orders/:id/track`) with Redis Stream `Last-Event-ID` replay, Prometheus `/metrics`, DLQ inspection/retry (`/api/ops/dlq`), the zero-dependency Live Dispatch Radar (`/`), and `/api/support/ask`.
3. **PostgreSQL 18 (Source of Truth):** Persists transactional state, strict order status transitions, `Idempotency-Key` request locking with canonical payload hashing, webhook deduplication, and the `dispatch_outbox`.
4. **Redis 8 & BullMQ:** Stores high-frequency rider coordinates (`riders:geo`), heartbeat sorted set (`riders:heartbeat`) with atomic Lua 60s offline eviction, cell-level surge demand/supply metrics, Lua sliding-window rate limiting, Pub/Sub multiplexing, and async BullMQ assign/timeout queues.
5. **Dispatch Worker:** Runs completely outside the HTTP request path. Relays `dispatch_outbox` rows via `FOR UPDATE SKIP LOCKED` to BullMQ, queries Redis GEO for nearest eligible riders within radius (respecting capacity, exclusions, route-detour 2-order batching, and surge multipliers), issues timed 30s offers, and redispatches automatically on expiry or rejection.

## Data Model (PostgreSQL)

| Table | Purpose |
| :--- | :--- |
| `users` | Auth principals and RBAC roles (`customer`, `restaurant`, `rider`, `admin`) |
| `restaurants` | Restaurant metadata and pickup coordinates (`lat`, `lng`) |
| `riders` | Rider identity, capacity `CHECK` constraint, online status, and periodic batched location persistence |
| `batches` | Paired-order route groupings (up to 2 orders per rider route) |
| `orders` | Order lifecycle state (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` / `CANCELLED`), `total`, `delivery_lat`/`lng`, `eta_sec`, `surge_multiplier`, `dispatch_state` |
| `order_events` | Immutable transition audit log (`order_id`, `event_type`, `from_status`, `to_status`, `created_at`) powering SSE feeds and tracking |
| `idempotency_keys` | Deduplicates repeated `POST /api/orders` calls via `Idempotency-Key` and canonical payload hashing |
| `processed_webhooks` | Deduplicates replayed `POST /api/payments/webhook` events after HMAC verification |
| `dispatch_outbox` | Transactional outbox ensuring `READY` transitions reliably trigger async dispatch |
| `dispatch_offers` | Timed rider offers (`30s` window) with partial unique pending-offer index and atomic accept/expire transitions |
| `rider_offer_exclusions` | Tracks riders who declined or timed out on an order to prevent immediate re-offer loops |

## Key Engineering Decisions & Trade-Offs

### 1. Preventing Double Assignment

* Dispatch happens asynchronously via `dispatch_outbox` (`FOR UPDATE SKIP LOCKED`) and BullMQ—never inside the HTTP request handler.
* Strict `orders -> riders` lock ordering prevents deadlocks across concurrent transactions.
* Moving `pendingCheck` into a separate `READ COMMITTED` query after `SELECT ... FOR UPDATE` on `riders` eliminated multi-offer flooding (`177 -> 0` raced `409`s in local 100/200 bursts and cut dispatch p99 by 63%).
* A partial unique pending-offer index and DB capacity `CHECK` constraint guarantee that parallel workers or simultaneous accepts never bind two riders to one order or exceed a rider's capacity.
* Verified under live HTTPS load (`100` riders, `300` orders): **0 / 0** client/DB double assignments.

### 2. Late Accept After Offer Timeout

* Each offer has a 30-second acceptance window enforced by a delayed BullMQ timeout job.
* On timeout, the offer is marked expired, the rider is recorded in `rider_offer_exclusions`, and the next nearest eligible rider is offered the order.
* If the original rider calls `POST /api/riders/:id/offers/:offerId/accept` late, the transaction verifies the offer is still pending and unexpired; otherwise it rejects the accept with `409` so the reassigned rider is never displaced.

### 3. Scaling High-Frequency Location Writes

* Pings arrive every \~5 seconds per rider. Writing every ping synchronously to PostgreSQL would bottleneck connection pools and row churn.
* Live writes go directly to Redis GEO (`riders:geo`) and heartbeat sorted set (`riders:heartbeat`) in memory ($O(\log N)$ updates and radius lookups).
* An atomic Lua sweep evicts silent riders (>60s without a ping) so they are excluded from dispatch, while dirty locations are flushed to PostgreSQL in batches.

### 4. Grounded AI Support (`POST /api/support/ask`)

* Uses Google Gemini (`GEMINI_API_KEY` from environment, never committed) with tool calling restricted to 4 read-only tools scoped strictly to the caller's authorized order.
* Validates status grounding post-generation and falls back deterministically if the LLM is unavailable or returns an ungrounded status, while also classifying delay reasons for ops.

### 5. Hosting & Latency Trade-Off (`t4g.small` Single Node)

* Running Docker Compose on a single `t4g.small` instance keeps cost minimal and operations simple for evaluation deployment.
* Under a 300-order burst over public TLS, median HTTP latency remains low (`93ms` p50), while tail latency rises (`2948ms` p95 / `5755ms` p99) due to single-node CPU burst queuing; zero requests failed or hit rate limits.
* **Next steps at higher scale:** Managed PostgreSQL with read replicas, dedicated Redis/BullMQ worker nodes, road-network ETA routing (OSRM/Valhalla), push-based WebSocket rider offers, and a full payment refund ledger.