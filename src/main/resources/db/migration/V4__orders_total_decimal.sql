-- Tomato Live v22: align orders.total column type with OrderEntity BigDecimal(12,2)
-- Existing values are preserved and rounded/converted to DECIMAL(12,2).
-- Note: MySQL 8.4 syntax (used by production profile with hibernate.ddl-auto=validate).
ALTER TABLE orders MODIFY COLUMN total DECIMAL(12, 2) NOT NULL;
