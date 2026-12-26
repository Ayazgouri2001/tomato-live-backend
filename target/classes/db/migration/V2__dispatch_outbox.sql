-- Tomato Live v6 durable dispatch outbox migration (MySQL 8 & H2 compatible)

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    active_order_key VARCHAR(64) UNIQUE,
    status VARCHAR(24) NOT NULL,
    created_at_epoch_ms BIGINT NOT NULL,
    updated_at_epoch_ms BIGINT NOT NULL
);
CREATE INDEX idx_dispatch_jobs_status ON dispatch_jobs(status, created_at_epoch_ms);
CREATE INDEX idx_dispatch_jobs_order ON dispatch_jobs(order_id);
