# Tomato Live — System Architecture

## 1. High-Level Overview
Tomato Live is a modular Spring Boot (Java) backend designed to handle 50,000+ daily orders with low-latency rider dispatch, real-time tracking, and strict concurrency safety.

- **Order API (`OrderController`, `OrderService`)**: Handles idempotent order creation (`Idempotency-Key`), role-based access (JWT), and strict state transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`).
- **Async Dispatch Engine (`DispatchQueue`, `DispatchWorker`)**: Decoupled from HTTP requests via an outbox/queue pattern. When an order becomes `READY`, the worker queries nearby active riders and sends sequential/batched offers with a 30-second acceptance timeout.
- **Location Store (`LocationStore`)**: Ingests 5-second rider GPS pings using Redis GEO / spatial indexing and expires riders silent for >60 seconds.
- **Realtime Gateway (`RealtimeService`)**: Uses Server-Sent Events (SSE) and Redis Pub/Sub to stream live rider coordinates, status changes, and dynamic ETAs to customers.
- **Payments & Refunds (`PaymentController`, `PaymentService`, `RefundWorker`)**: Verifies HMAC-SHA256 webhook signatures (`X-Signature`), enforces replay protection/idempotency, and transitions orders to `ACCEPTED` only on `payment.succeeded`.
- **AI Support (`SupportController`, `SupportService`)**: Answers customer queries ("where is my order?", "why is it late?") strictly grounded in real-time order state and event logs, classifying operational delays without hallucinating status.

## 2. Concurrency & Edge-Case Handling (Walkthrough Reference)
- **Preventing Double Assignment**: Offer acceptance (`POST /api/riders/:id/offers/:offerId/accept`) uses atomic database locking / conditional updates on both the order and rider's active capacity. Only one transaction can claim an unassigned order, and a rider's active order count never exceeds `rider_capacity`.
- **Late Offer Acceptance (After 30s Timeout)**: Each offer has an `expires_at` timestamp (30 seconds). If a rider tries to accept after expiration, the state check rejects the request (HTTP 409/410) because the worker has already expired the offer and dispatched it to the next nearest rider.
- **Scaling Location Writes**: High-frequency 5-second GPS pings write directly to in-memory/Redis geospatial structures with TTLs rather than hitting relational DB rows on every ping, keeping DB load low while supporting fast radius queries.