-- Create databases if not exists
CREATE DATABASE IF NOT EXISTS ecommerce_data;
CREATE DATABASE IF NOT EXISTS airflow_db;

-- Use ecommerce_data for table definitions
USE ecommerce_data;

-- 1. Staging Table: raw_orders
CREATE TABLE IF NOT EXISTS raw_orders (
    order_id VARCHAR(255) PRIMARY KEY,
    customer_id VARCHAR(255),
    product_name TEXT,
    item_price DECIMAL(10,2),
    quantity INT,
    order_date DATETIME,
    load_timestamp DATETIME
);

-- 2. Warehouse Table: fact_orders
CREATE TABLE IF NOT EXISTS fact_orders (
    order_sk INT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(255) UNIQUE,
    customer_id VARCHAR(255),
    product_name TEXT,
    total_order_value DECIMAL(10,2),
    order_date DATETIME,
    processed_timestamp DATETIME
);

-- 3. Quarantine Table: error_records
CREATE TABLE IF NOT EXISTS error_records (
    error_id INT AUTO_INCREMENT PRIMARY KEY,
    source_data JSON,
    error_message TEXT,
    detected_at DATETIME
);

-- 4. Ingestion Tracking Table: ingested_files
CREATE TABLE IF NOT EXISTS ingested_files (
    filename VARCHAR(255) PRIMARY KEY,
    ingested_at DATETIME
);
