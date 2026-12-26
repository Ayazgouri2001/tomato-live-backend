-- Tomato Live v21 schema evolution (MySQL 8 & H2 compatible)

-- Separate status update timestamp (used for delay classification) from rider GPS update timestamp
ALTER TABLE orders ADD COLUMN status_updated_at_epoch_ms BIGINT NOT NULL DEFAULT 0;
ALTER TABLE orders ADD COLUMN location_updated_at_epoch_ms BIGINT;
UPDATE orders SET status_updated_at_epoch_ms = updated_at_epoch_ms WHERE status_updated_at_epoch_ms = 0;

-- Store SHA-256 payload hash on webhook_events for strict duplicate conflict detection (409 on mismatch)
ALTER TABLE webhook_events ADD COLUMN payload_hash VARCHAR(128);

-- Add retry backoff and dead-letter support to durable dispatch outbox jobs
ALTER TABLE dispatch_jobs ADD COLUMN attempts INT NOT NULL DEFAULT 0;
ALTER TABLE dispatch_jobs ADD COLUMN next_attempt_at_epoch_ms BIGINT NOT NULL DEFAULT 0;

-- Composite indexes for replay, dispatch sweeps, and role lookups
CREATE INDEX idx_order_events_order_id ON order_events(order_id, id);
CREATE INDEX idx_orders_status_rider ON orders(status, rider_id);
CREATE INDEX idx_actors_role ON actors(role);
CREATE INDEX idx_dispatch_jobs_status_next ON dispatch_jobs(status, next_attempt_at_epoch_ms, created_at_epoch_ms);
