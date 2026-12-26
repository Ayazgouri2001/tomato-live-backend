
-- V6: Recovery, retry, locking, and gateway reference columns

ALTER TABLE refund_jobs
    ADD COLUMN attempts INT NOT NULL DEFAULT 0;

ALTER TABLE refund_jobs
    ADD COLUMN max_attempts INT NOT NULL DEFAULT 5;

ALTER TABLE refund_jobs
    ADD COLUMN next_attempt_at_epoch_ms BIGINT NOT NULL DEFAULT 0;

ALTER TABLE refund_jobs
    ADD COLUMN locked_by VARCHAR(100) NULL;

ALTER TABLE refund_jobs
    ADD COLUMN locked_at_epoch_ms BIGINT NULL;

ALTER TABLE refund_jobs
    ADD COLUMN last_error VARCHAR(500) NULL;

ALTER TABLE refund_jobs
    ADD COLUMN gateway_refund_id VARCHAR(120) NULL;
