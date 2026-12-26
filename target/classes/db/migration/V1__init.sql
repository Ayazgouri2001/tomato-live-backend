-- Tomato Live v3/v4 initial relational schema (MySQL 8 & H2 compatible)

CREATE TABLE IF NOT EXISTS actors (
    id VARCHAR(64) PRIMARY KEY,
    role VARCHAR(32) NOT NULL,
    name VARCHAR(255) NOT NULL DEFAULT '',
    email VARCHAR(255) UNIQUE,
    password_hash VARCHAR(255),
    capacity INT NOT NULL DEFAULT 2,
    active_orders INT NOT NULL DEFAULT 0,
    lat DOUBLE,
    lng DOUBLE,
    created_at_epoch_ms BIGINT NOT NULL,
    version BIGINT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS orders (
    id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL,
    restaurant_id VARCHAR(64) NOT NULL,
    rider_id VARCHAR(64),
    status VARCHAR(32) NOT NULL,
    payment_status VARCHAR(32) NOT NULL,
    total DOUBLE NOT NULL,
    items_json LONGTEXT NOT NULL,
    pickup_lat DOUBLE,
    pickup_lng DOUBLE,
    dropoff_lat DOUBLE,
    dropoff_lng DOUBLE,
    eta_seconds INT,
    surge_multiplier DOUBLE NOT NULL DEFAULT 1.0,
    batch_id VARCHAR(64),
    notes VARCHAR(500),
    created_at_epoch_ms BIGINT NOT NULL,
    updated_at_epoch_ms BIGINT NOT NULL,
    version BIGINT DEFAULT 0
);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_rider ON orders(rider_id);
CREATE INDEX idx_orders_customer ON orders(customer_id);

CREATE TABLE IF NOT EXISTS order_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    from_status VARCHAR(32),
    to_status VARCHAR(32) NOT NULL,
    actor_id VARCHAR(64),
    actor_role VARCHAR(32),
    reason VARCHAR(500),
    created_at_epoch_ms BIGINT NOT NULL
);
CREATE INDEX idx_order_events_order ON order_events(order_id);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    rider_id VARCHAR(64) NOT NULL,
    active_order_key VARCHAR(64) UNIQUE,
    status VARCHAR(32) NOT NULL,
    distance_km DOUBLE,
    surge_multiplier DOUBLE NOT NULL DEFAULT 1.0,
    created_at_epoch_ms BIGINT NOT NULL,
    expires_at_epoch_ms BIGINT NOT NULL,
    responded_at_epoch_ms BIGINT,
    version BIGINT DEFAULT 0
);
CREATE INDEX idx_offers_rider_status ON dispatch_offers(rider_id, status);
CREATE INDEX idx_offers_order_status ON dispatch_offers(order_id, status);
CREATE INDEX idx_offers_expires ON dispatch_offers(status, expires_at_epoch_ms);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idem_key VARCHAR(255) PRIMARY KEY,
    actor_id VARCHAR(64) NOT NULL,
    payload_hash VARCHAR(128) NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    created_at_epoch_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS webhook_events (
    event_id VARCHAR(255) PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    payload_json LONGTEXT NOT NULL,
    processed_at_epoch_ms BIGINT NOT NULL
);
