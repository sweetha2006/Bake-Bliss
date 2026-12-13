-- Apply once before running order_consumer.py.
-- Supports guest checkout without inserting synthetic customer accounts/passwords,
-- stores the producer's order reference for idempotency, and preserves delivery
-- and cake customization details that are not present in the original schema.

ALTER TABLE orders
    MODIFY COLUMN customer_id INT NULL,
    ADD COLUMN order_ref VARCHAR(32) NULL AFTER order_id,
    ADD COLUMN customer_name VARCHAR(120) NULL AFTER customer_id,
    ADD COLUMN customer_email VARCHAR(254) NULL AFTER customer_name,
    ADD COLUMN customer_phone VARCHAR(32) NULL AFTER customer_email,
    ADD COLUMN customer_address TEXT NULL AFTER customer_phone,
    ADD COLUMN delivery_date DATE NULL AFTER customer_address,
    ADD COLUMN delivery_time VARCHAR(40) NULL AFTER delivery_date,
    ADD COLUMN delivery_instructions VARCHAR(300) NULL AFTER delivery_time;

-- Preserve a stable key for orders created before this migration.
UPDATE orders
SET order_ref = CONCAT('LEGACY-', order_id)
WHERE order_ref IS NULL;

ALTER TABLE orders
    MODIFY COLUMN order_ref VARCHAR(32) NOT NULL,
    ADD UNIQUE KEY uq_orders_order_ref (order_ref);

ALTER TABLE order_items
    ADD COLUMN weight VARCHAR(20) NOT NULL DEFAULT '500 g' AFTER item_total,
    ADD COLUMN cake_message VARCHAR(120) NOT NULL DEFAULT '' AFTER weight;
