# Tomato Live v25 — Java 17 / Spring Boot 3

Tomato Live is a food delivery order dispatch and live tracking backend **designed for** a target throughput of 50,000 orders/day in a single city. Actual production throughput, JUnit test passage, MySQL/Redis integration, and container health must be verified in your local JDK 17 / Maven / Docker environment before submission.

## What's Fixed in v25
1. **Refund processing worker & recovery fields (`V6__refund_job_recovery.sql`, `RefundJobEntity.java`, `RefundJobRepository.java`, `RefundWorker.java`):** Added `attempts`, `max_attempts`, `next_attempt_at_epoch_ms`, `locked_by`, `locked_at_epoch_ms`, `last_error`, and `gateway_refund_id`. `RefundWorker` claims due `PENDING` jobs atomically via CAS, recovers stale `PROCESSING` locks (`> 60s`), invokes a deterministic idempotent gateway adapter (`refund:<orderId>`), transitions orders from `REFUND_PENDING` → `REFUNDED` on success, retries transient failures with exponential backoff (`2^attempts * 1000ms`, capped at `60s`), and moves exhausted jobs to `DEAD_LETTER`.
2. **Freshness-aware iterative Redis GEO scan (`LocationStore.java`):** `ATOMIC_NEAREST_SCRIPT` now scans expanding `COUNT` windows (`100 → 200 → 400 → 800 → 1600`) inside Redis Lua until enough fresh riders are found or candidates are exhausted, so offline riders in the nearest 100 never hide online rider #101.
3. **Atomic rider-level pending-offer reservation (`ActorRepository.java`, `DispatchWorker.java`):** `executeProcessOrderDispatchTx()` acquires `actorRepo.findByIdForUpdate(candidateRiderId)` (consistent lock order: `order → rider`) and re-checks `activeOrders + freshPending < capacity` before inserting an offer, preventing multi-instance over-offering.
4. **Degraded Redis Pub/Sub visibility (`RealtimeService.java`):** When Redis Pub/Sub publish fails, local fallback events carry `degraded_fanout: true` and log explicitly that other replicas rely on DB replay / snapshot resync.
5. **Docker Compose trusted proxy forwarding (`docker-compose.yml`):** Explicitly forwards `FORWARD_HEADERS_STRATEGY=${FORWARD_HEADERS_STRATEGY:-none}` (`framework`/`native` only behind a trusted reverse proxy).
6. **Hard JSON/webhook body size limit (`RequestSizeLimitFilter.java`):** `@Order(0)` servlet filter enforces a `1 MB` maximum body size on `POST`/`PUT`/`PATCH` requests (both `Content-Length` and chunked streams), returning `413 REQUEST_TOO_LARGE`.
7. **Rider-specific ETA update guard (`OrderRepository.java`, `OrderService.java`):** Added `AND o.riderId = :riderId` to `updateLocationEta(orderId, riderId, etaSeconds, now)` so stale GPS updates from a previous rider never mutate a reassigned order.
8. **Stricter AI note guard (`SupportService.java`):** Rejects unsupported operational causes, promises/ETAs (`will`, `soon`, `minute`, `refund`, `guarantee`, etc.), digits/IDs/statuses, and caps optional phrasing notes at `180` chars.
9. **SSE cursor validation & replay cap (`OrderController.java`):** Rejects negative/malformed `Last-Event-ID` cursors and caps replay at `MAX_REPLAY_EVENTS = 500`, setting `resync_required: true` on `order.snapshot` so clients resync cleanly instead of streaming unbounded history.
10. **Integration tests (`TomatoLiveIntegrationTest.java`):** Updated `updateLocationEta` test to verify wrong-rider rejection and added 3 V25 tests — **32** JUnit `@Test` methods total.

## Multi-Instance SSE & Location Recovery Tradeoff
- **Order status events (`Last-Event-ID`):** Durably persisted in `order_events` and replayed chronologically in bounded 100-row batches (up to `500` events per reconnect; older cursors receive `resync_required: true` on `order.snapshot`).
- **Live fan-out:** Redis Pub/Sub (`tomato:sse:<orderId>`) provides best-effort multi-instance fan-out across replicas. On Redis failure, local delivery marks `degraded_fanout: true`.
- **High-frequency rider GPS pings:** Not persisted row-by-row into `order_events` to keep DB write load lean. After a reconnect or Redis hiccup, clients recover the latest authoritative location/ETA via `order.snapshot` (full intermediate GPS path replay would require a separate time-series store or Redis Streams).

## Production Deployment (MySQL + Redis)
```bash
cp .env.example .env
# Edit .env to set strong JWT_SECRET (>= 32 chars), PAYMENT_WEBHOOK_SECRET,
# SPRING_PROFILES_ACTIVE=mysql, REDIS_ENABLED=true, ENABLE_EVAL_HOOKS=false
# Set FORWARD_HEADERS_STRATEGY=framework (or native) if behind a trusted proxy/LB
docker compose up --build
```

## Evaluator / Simulation Setup (Local Demo & Benchmarks)
```bash
cp .env.eval.example .env
mvn test
docker compose up --build
java scripts/Simulator.java http://localhost:8080 100 200
```

## Earlier Audit Milestones (v21–v24)
- **v24:** Paid cancellation → `REFUND_PENDING` + `refund_jobs` outbox (`V5__refund_outbox.sql`), `DispatchWorker` SLF4J logging + exponential backoff, `ProductionConfigValidator` startup guard, `SseLease.renew()` failure close, atomic `updateLocationEta`, `@Size(max=50)`/`@Size(max=120)`, `GlobalExceptionHandler` HTTP 400 mapping, and `Simulator` assertions.
- **v23:** Fresh expiry timestamp after lock acquisition in `DispatchWorker.executeAcceptOfferTx()`, per-connection Redis Sorted Set SSE leases, `limit + 1` history pagination, batch rider/offer lookups, and `BigDecimal` + `@Digits` DTO validation.
- **v22:** `V4__orders_total_decimal.sql`, canonical idempotency hash, single-tx snapshot+cursor, async SSE slot accounting, stale GPS ETA guard, and secret hygiene.
- **v21:** Support/Ops RBAC, minimal `/health` liveness, strict payment state machine with SHA-256 `payload_hash` (`V3__v21_schema.sql`), separated `status_updated_at_epoch_ms` vs `location_updated_at_epoch_ms`, `DEAD_LETTER` dispatch backoff, and real HTTP 125-event SSE replay test.
## Live Deployment & Test Logins
- **Live Base URL:** `https://tomato-live-backend-production-6499cf0e.up.railway.app`
- **Health Check:** `GET /health`
- **Interactive API Docs:** `GET /docs`

### Generating Test Actors & JWT Tokens (`/api/eval/actors`)
When `ENABLE_EVAL_HOOKS=true`, evaluators can instantly provision test riders, restaurants, and customers with valid Bearer JWT tokens:
```bash
curl -X POST [https://tomato-live-backend-production-6499cf0e.up.railway.app/api/eval/actors](https://tomato-live-backend-production-6499cf0e.up.railway.app/api/eval/actors) \
  -H "Content-Type: application/json" \
  -d '{"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'