-- Payment tender summaries used by the admin dashboard.
CREATE TABLE IF NOT EXISTS analytics_payment_method (
    method VARCHAR(50) NOT NULL PRIMARY KEY,
    order_count BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
