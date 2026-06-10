-- ============================================================
-- DustiniaDelixia Groceria — ClickHouse Schema
-- Customer Experience Analysis
-- ============================================================

CREATE DATABASE IF NOT EXISTS dustinia;

-- ============================================================
-- RAW TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS dustinia.orders (
    order_id String,
    customer_id String,
    order_status String,
    order_purchase_timestamp DateTime,
    order_approved_at Nullable(DateTime),
    order_delivered_carrier_date Nullable(DateTime),
    order_delivered_customer_date Nullable(DateTime),
    order_estimated_delivery_date Nullable(DateTime)
) ENGINE = MergeTree()
ORDER BY (order_id);

CREATE TABLE IF NOT EXISTS dustinia.order_reviews (
    review_id String,
    order_id String,
    review_score UInt8,
    review_comment_title Nullable(String),
    review_comment_message Nullable(String),
    review_creation_date DateTime,
    review_answer_timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (order_id, review_id);

CREATE TABLE IF NOT EXISTS dustinia.order_items (
    order_id String,
    order_item_id UInt32,
    product_id String,
    seller_id String,
    shipping_limit_date DateTime,
    price Float64,
    freight_value Float64
) ENGINE = MergeTree()
ORDER BY (order_id, order_item_id);

CREATE TABLE IF NOT EXISTS dustinia.order_payments (
    order_id String,
    payment_sequential UInt32,
    payment_type String,
    payment_installments UInt32,
    payment_value Float64
) ENGINE = MergeTree()
ORDER BY (order_id, payment_sequential);

CREATE TABLE IF NOT EXISTS dustinia.customers (
    customer_id String,
    customer_unique_id String,
    customer_zip_code_prefix UInt32,
    customer_city String,
    customer_state String
) ENGINE = MergeTree()
ORDER BY (customer_id);

CREATE TABLE IF NOT EXISTS dustinia.sellers (
    seller_id String,
    seller_zip_code_prefix UInt32,
    seller_city String,
    seller_state String
) ENGINE = MergeTree()
ORDER BY (seller_id);

CREATE TABLE IF NOT EXISTS dustinia.products (
    product_id String,
    product_category_name Nullable(String),
    product_name_lenght Nullable(Float64),
    product_description_lenght Nullable(Float64),
    product_photos_qty Nullable(Float64),
    product_weight_g Nullable(Float64),
    product_length_cm Nullable(Float64),
    product_height_cm Nullable(Float64),
    product_width_cm Nullable(Float64)
) ENGINE = MergeTree()
ORDER BY (product_id);

CREATE TABLE IF NOT EXISTS dustinia.category_translation (
    product_category_name String,
    product_category_name_english String
) ENGINE = MergeTree()
ORDER BY (product_category_name);

CREATE TABLE IF NOT EXISTS dustinia.geolocation (
    geolocation_zip_code_prefix UInt32,
    geolocation_lat Float64,
    geolocation_lng Float64,
    geolocation_city String,
    geolocation_state String
) ENGINE = MergeTree()
ORDER BY (geolocation_zip_code_prefix);

-- ============================================================
-- ANALYSIS TABLES (populated by Airflow)
-- ============================================================

-- Sentiment analysis results
CREATE TABLE IF NOT EXISTS dustinia.review_sentiment (
    review_id String,
    order_id String,
    review_score UInt8,
    review_comment_message Nullable(String),
    sentiment_polarity Float64,
    sentiment_label String,
    vader_compound Float64,
    vader_label String
) ENGINE = MergeTree()
ORDER BY (order_id, review_id);

-- RFM customer segmentation
CREATE TABLE IF NOT EXISTS dustinia.customer_rfm (
    customer_unique_id String,
    recency_days UInt32,
    frequency UInt32,
    monetary Float64,
    r_score UInt8,
    f_score UInt8,
    m_score UInt8,
    rfm_score Float64,
    segment String
) ENGINE = MergeTree()
ORDER BY (customer_unique_id);

-- Review score prediction features & results
CREATE TABLE IF NOT EXISTS dustinia.review_prediction (
    order_id String,
    actual_score UInt8,
    predicted_score Float64,
    delivery_delay_days Float64,
    freight_value Float64,
    price Float64,
    payment_installments UInt32,
    product_category Nullable(String),
    seller_state Nullable(String),
    customer_state String
) ENGINE = MergeTree()
ORDER BY (order_id);

-- ============================================================
-- ANALYTICAL VIEWS (materialized views for dashboard queries)
-- ============================================================

-- View 1: Review + Delivery Analysis (pre-joined)
CREATE TABLE IF NOT EXISTS dustinia.mv_review_delivery ENGINE = MergeTree() ORDER BY (order_id) AS
SELECT
    o.order_id AS order_id,
    o.customer_id AS customer_id,
    o.order_status AS order_status,
    o.order_purchase_timestamp AS order_purchase_timestamp,
    o.order_approved_at AS order_approved_at,
    o.order_delivered_carrier_date AS order_delivered_carrier_date,
    o.order_delivered_customer_date AS order_delivered_customer_date,
    o.order_estimated_delivery_date AS order_estimated_delivery_date,
    r.review_id AS review_id,
    r.review_score AS review_score,
    r.review_comment_message AS review_comment_message,
    r.review_creation_date AS review_creation_date,
    c.customer_city AS customer_city,
    c.customer_state AS customer_state,
    dateDiff('day', o.order_purchase_timestamp, 
             coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date)) AS actual_delivery_days,
    dateDiff('day', o.order_purchase_timestamp, o.order_estimated_delivery_date) AS estimated_delivery_days,
    dateDiff('day', o.order_estimated_delivery_date, 
             coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date)) AS delivery_delay_days,
    if(o.order_delivered_customer_date > o.order_estimated_delivery_date, 1, 0) AS is_late
FROM dustinia.orders AS o
INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
INNER JOIN dustinia.customers AS c ON o.customer_id = c.customer_id;

-- View 2: Seller Performance
CREATE TABLE IF NOT EXISTS dustinia.mv_seller_performance ENGINE = MergeTree() ORDER BY (seller_id) AS
SELECT
    oi.seller_id AS seller_id,
    s.seller_city AS seller_city,
    s.seller_state AS seller_state,
    count(DISTINCT oi.order_id) AS total_orders,
    avg(r.review_score) AS avg_review_score,
    countIf(r.review_score <= 2) AS bad_reviews,
    countIf(r.review_score >= 4) AS good_reviews,
    sum(oi.price) AS total_revenue,
    avg(oi.freight_value) AS avg_freight
FROM dustinia.order_items AS oi
INNER JOIN dustinia.order_reviews AS r ON oi.order_id = r.order_id
INNER JOIN dustinia.sellers AS s ON oi.seller_id = s.seller_id
GROUP BY oi.seller_id, s.seller_city, s.seller_state;

-- View 3: Category Review Performance
CREATE TABLE IF NOT EXISTS dustinia.mv_category_review ENGINE = MergeTree() ORDER BY (category) AS
SELECT
    coalesce(ct.product_category_name_english, p.product_category_name, 'unknown') AS category,
    count(DISTINCT oi.order_id) AS total_orders,
    avg(r.review_score) AS avg_review_score,
    countIf(r.review_score <= 2) AS bad_reviews,
    countIf(r.review_score >= 4) AS good_reviews,
    avg(oi.price) AS avg_price,
    avg(oi.freight_value) AS avg_freight
FROM dustinia.order_items AS oi
INNER JOIN dustinia.products AS p ON oi.product_id = p.product_id
LEFT JOIN dustinia.category_translation AS ct ON p.product_category_name = ct.product_category_name
INNER JOIN dustinia.order_reviews AS r ON oi.order_id = r.order_id
GROUP BY category;

-- View 4: Geographic Review Analysis
CREATE TABLE IF NOT EXISTS dustinia.mv_geographic_review ENGINE = MergeTree() ORDER BY (customer_state, customer_city) AS
SELECT
    c.customer_state AS customer_state,
    c.customer_city AS customer_city,
    count(DISTINCT o.order_id) AS total_orders,
    avg(r.review_score) AS avg_review_score,
    countIf(r.review_score <= 2) AS bad_reviews,
    countIf(r.review_score >= 4) AS good_reviews,
    avg(dateDiff('day', o.order_estimated_delivery_date, 
        coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date))) AS avg_delay_days
FROM dustinia.orders AS o
INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
INNER JOIN dustinia.customers AS c ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
GROUP BY c.customer_state, c.customer_city;

-- View 5: Monthly Trend Analysis
CREATE TABLE IF NOT EXISTS dustinia.mv_monthly_trend ENGINE = MergeTree() ORDER BY (month) AS
SELECT
    toStartOfMonth(o.order_purchase_timestamp) AS month,
    count(DISTINCT o.order_id) AS total_orders,
    avg(r.review_score) AS avg_review_score,
    countIf(r.review_score = 5) AS score_5,
    countIf(r.review_score = 4) AS score_4,
    countIf(r.review_score = 3) AS score_3,
    countIf(r.review_score = 2) AS score_2,
    countIf(r.review_score = 1) AS score_1,
    avg(dateDiff('day', o.order_purchase_timestamp,
        coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date))) AS avg_delivery_days,
    countIf(o.order_delivered_customer_date > o.order_estimated_delivery_date) AS late_deliveries
FROM dustinia.orders AS o
INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
WHERE o.order_status = 'delivered'
GROUP BY month
ORDER BY month;
