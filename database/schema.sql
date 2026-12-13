-- Clean-install schema for Bake & Bliss. Existing installations should apply
-- database/migrations/001_order_consumer_guest_dedup.sql,
-- database/migrations/002_sales_analytics.sql and
-- database/migrations/003_payment_method_analytics.sql instead.
CREATE DATABASE IF NOT EXISTS bake_bliss
  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE bake_bliss;

CREATE TABLE IF NOT EXISTS customers (
    customer_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL UNIQUE,
    phone VARCHAR(15) DEFAULT NULL,
    address TEXT,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    password_hash VARCHAR(255) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS cakes (
    cake_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    cake_name VARCHAR(100) NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    category VARCHAR(50) DEFAULT NULL,
    stock INT DEFAULT 0,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS orders (
    order_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    order_ref VARCHAR(32) NOT NULL UNIQUE,
    customer_id INT NULL,
    customer_name VARCHAR(120) NULL,
    customer_email VARCHAR(254) NULL,
    customer_phone VARCHAR(32) NULL,
    customer_address TEXT NULL,
    delivery_date DATE NULL,
    delivery_time VARCHAR(40) NULL,
    delivery_instructions VARCHAR(300) NULL,
    order_date TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    subtotal DECIMAL(10,2) NOT NULL,
    delivery_charge DECIMAL(10,2) DEFAULT 0.00,
    discount DECIMAL(10,2) DEFAULT 0.00,
    total_amount DECIMAL(10,2) NOT NULL,
    payment_method VARCHAR(50) DEFAULT NULL,
    payment_status VARCHAR(30) DEFAULT 'Pending',
    order_status VARCHAR(30) DEFAULT 'Placed',
    CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS order_items (
    item_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    order_id INT NOT NULL,
    cake_id INT NOT NULL,
    cake_name VARCHAR(100) NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    quantity INT NOT NULL,
    item_total DECIMAL(10,2) NOT NULL,
    weight VARCHAR(20) NOT NULL DEFAULT '500 g',
    cake_message VARCHAR(120) NOT NULL DEFAULT '',
    CONSTRAINT fk_order_items_order FOREIGN KEY (order_id) REFERENCES orders(order_id),
    CONSTRAINT fk_order_items_cake FOREIGN KEY (cake_id) REFERENCES cakes(cake_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS analytics_overview (
    snapshot_id TINYINT NOT NULL PRIMARY KEY,
    total_orders BIGINT UNSIGNED NOT NULL DEFAULT 0,
    total_sales DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    total_quantity BIGINT UNSIGNED NOT NULL DEFAULT 0,
    refreshed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS analytics_daily_sales (
    sales_date DATE NOT NULL PRIMARY KEY,
    order_count BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    total_quantity BIGINT UNSIGNED NOT NULL DEFAULT 0
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS analytics_best_selling_cakes (
    cake_id INT NOT NULL PRIMARY KEY,
    cake_name VARCHAR(100) NOT NULL,
    quantity_sold BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    rank_position INT UNSIGNED NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS analytics_payment_status (
    status VARCHAR(30) NOT NULL PRIMARY KEY,
    order_count BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS analytics_payment_method (
    method VARCHAR(50) NOT NULL PRIMARY KEY,
    order_count BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS analytics_order_status (
    status VARCHAR(30) NOT NULL PRIMARY KEY,
    order_count BIGINT UNSIGNED NOT NULL DEFAULT 0,
    revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
