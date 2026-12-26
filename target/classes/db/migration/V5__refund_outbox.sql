-- Tomato Live v24: durable refund/reconciliation outbox for paid order cancellations & late webhooks
CREATE TABLE IF NOT EXISTS refund_jobs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL UNIQUE,
    amount DECIMAL(12, 2) NOT NULL,
    status VARCHAR(24) NOT NULL,
    reason VARCHAR(500) NOT NULL,
    created_at_epoch_ms BIGINT NOT NULL,
    updated_at_epoch_ms BIGINT NOT NULL
);
CREATE INDEX idx_refund_jobs_status ON refund_jobs(status, created_at_epoch_ms);
