-- Katalog query untuk eksplorasi visualisasi di Metabase.
-- Tabel sumber: Database dustinia di ClickHouse.
-- Salin satu per satu ke SQL Editor di Metabase.

-- =========================================================
-- NUMBER CARD — KPI Utama (Single Value)
-- =========================================================

-- Q1 — Rata-rata Skor Review (CSAT) keseluruhan
SELECT avg(review_score) FROM dustinia.order_reviews;

-- Q2 — Total pesanan yang masuk ke sistem
SELECT count(DISTINCT order_id) FROM dustinia.orders;

-- Q3 — Persentase pesanan yang mengalami keterlambatan pengiriman
SELECT countIf(order_delivered_customer_date > order_estimated_delivery_date) * 100.0 / count() 
FROM dustinia.orders 
WHERE order_status = 'delivered';

-- Q4 — Total nilai transaksi / revenue (Monetary)
SELECT sum(payment_value) FROM dustinia.order_payments;

-- Q5 — Rata-rata durasi pengiriman aktual (dalam hari)
SELECT avg(dateDiff('day', order_purchase_timestamp, order_delivered_customer_date)) 
FROM dustinia.orders 
WHERE order_status = 'delivered' AND order_delivered_customer_date IS NOT NULL;


-- =========================================================
-- TREN BULANAN — Line / Combo Chart
-- =========================================================

-- Q6 — Tren volume pesanan dan rata-rata skor review bulanan
SELECT month, total_orders, avg_review_score
FROM dustinia.mv_monthly_trend
ORDER BY month;


-- =========================================================
-- ANALISIS KETERLAMBATAN PENGIRIMAN — Bar / Scatter Plot
-- =========================================================

-- Q7 — Hubungan selisih hari pengiriman (delay) dengan rata-rata skor review
SELECT delivery_delay_days, avg(review_score) AS avg_review
FROM dustinia.mv_review_delivery
GROUP BY delivery_delay_days
HAVING delivery_delay_days BETWEEN -30 AND 30
ORDER BY delivery_delay_days;

-- Q8 — Rata-rata skor review untuk pesanan tepat waktu vs terlambat
SELECT 
    if(order_delivered_customer_date > order_estimated_delivery_date, 'Terlambat', 'Tepat Waktu') AS status_pengiriman,
    avg(review_score) AS avg_review,
    count() AS total_pesanan
FROM dustinia.mv_review_delivery
GROUP BY status_pengiriman;


-- =========================================================
-- ANALISIS KATEGORI PRODUK & SELLER — Horizontal Bar Chart
-- =========================================================

-- Q9 — Top 10 kategori produk dengan review score terendah (minimum 50 order)
SELECT category, avg_review_score, total_orders
FROM dustinia.mv_category_review
WHERE total_orders >= 50
ORDER BY avg_review_score ASC
LIMIT 10;

-- Q10 — Top 10 seller dengan nilai transaksi (monetary) tertinggi beserta rata-rata ratingnya
SELECT seller_id, total_revenue, avg_review_score
FROM dustinia.mv_seller_performance
ORDER BY total_revenue DESC
LIMIT 10;


-- =========================================================
-- ANALISIS GEOGRAFIS — Map / Bar Chart
-- =========================================================

-- Q11 — Distribusi rata-rata skor review dan rata-rata keterlambatan per provinsi pelanggan
SELECT customer_state, avg(review_score) AS avg_review, avg(delivery_delay_days) AS avg_delay_days
FROM dustinia.mv_review_delivery
GROUP BY customer_state
ORDER BY avg_review ASC;


-- =========================================================
-- FITUR ADVANCED 1: SENTIMENT ANALYSIS — Pie / Donut Chart
-- =========================================================

-- Q12 — Distribusi label sentimen hasil analisis VADER
SELECT vader_label, count() AS total_reviews
FROM dustinia.review_sentiment
GROUP BY vader_label;

-- Q13 — Rata-rata nilai polaritas sentimen berdasarkan skor rating review
SELECT review_score, avg(sentiment_polarity) AS avg_polarity, avg(vader_compound) AS avg_vader_compound
FROM dustinia.review_sentiment
GROUP BY review_score
ORDER BY review_score;


-- =========================================================
-- FITUR ADVANCED 2: RFM CUSTOMER SEGMENTATION — Bar Chart
-- =========================================================

-- Q14 — Sebaran jumlah pelanggan per segmen RFM
SELECT segment, count() AS total_customers
FROM dustinia.customer_rfm
GROUP BY segment
ORDER BY total_customers DESC;

-- Q15 — Rata-rata nilai transaksi (Monetary) dan frekuensi pembelian per segmen RFM
SELECT segment, avg(monetary) AS avg_monetary, avg(frequency) AS avg_frequency
FROM dustinia.customer_rfm
GROUP BY segment
ORDER BY avg_monetary DESC;


-- =========================================================
-- FITUR ADVANCED 3: PREDICTOR MODEL — Scatter / Line Chart
-- =========================================================

-- Q16 — Perbandingan skor rating aktual dengan rata-rata skor rating hasil prediksi model ML
SELECT actual_score, avg(predicted_score) AS avg_predicted
FROM dustinia.review_prediction
GROUP BY actual_score
ORDER BY actual_score;
