"""
DustiniaDelixia Groceria — Customer Experience Analysis DAG
============================================================
Full ETL pipeline: CSV → ClickHouse → Analysis (Sentiment, RFM, Prediction)
Author: Agil Lukman Hakim Muchdi (5025241037)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import clickhouse_connect
import pandas as pd
import os
import logging

logger = logging.getLogger(__name__)

# ============================================================
# CONFIG
# ============================================================
CH_HOST = "clickhouse-server"
CH_PORT = 8123
CH_USER = "admin"
CH_PASS = "rahasia"
CH_DB = "dustinia"
DATA_DIR = "/opt/airflow/data/raw"
PROCESSED_DIR = "/opt/airflow/data/processed"

default_args = {
    "owner": "agil",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    dag_id="cx_analysis_pipeline",
    default_args=default_args,
    description="Customer Experience Analysis - DustiniaDelixia Groceria",
    schedule_interval=None,
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["mci", "final-project", "cx-analysis"],
)


def get_client():
    return clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASS
    )


# ============================================================
# TASK 1: CREATE TABLES
# ============================================================
def create_tables():
    client = get_client()
    sql_path = "/opt/airflow/dags/init_clickhouse.sql"
    if not os.path.exists(sql_path):
        sql_path = "/docker-entrypoint-initdb.d/init.sql"

    # Read and execute SQL statements individually
    client.command("CREATE DATABASE IF NOT EXISTS dustinia")

    tables_sql = [
        """CREATE TABLE IF NOT EXISTS dustinia.orders (
            order_id String, customer_id String, order_status String,
            order_purchase_timestamp DateTime,
            order_approved_at Nullable(DateTime),
            order_delivered_carrier_date Nullable(DateTime),
            order_delivered_customer_date Nullable(DateTime),
            order_estimated_delivery_date Nullable(DateTime)
        ) ENGINE = MergeTree() ORDER BY (order_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.order_reviews (
            review_id String, order_id String, review_score UInt8,
            review_comment_title Nullable(String),
            review_comment_message Nullable(String),
            review_creation_date DateTime, review_answer_timestamp DateTime
        ) ENGINE = MergeTree() ORDER BY (order_id, review_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.order_items (
            order_id String, order_item_id UInt32, product_id String,
            seller_id String, shipping_limit_date DateTime,
            price Float64, freight_value Float64
        ) ENGINE = MergeTree() ORDER BY (order_id, order_item_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.order_payments (
            order_id String, payment_sequential UInt32,
            payment_type String, payment_installments UInt32,
            payment_value Float64
        ) ENGINE = MergeTree() ORDER BY (order_id, payment_sequential)""",

        """CREATE TABLE IF NOT EXISTS dustinia.customers (
            customer_id String, customer_unique_id String,
            customer_zip_code_prefix UInt32, customer_city String,
            customer_state String
        ) ENGINE = MergeTree() ORDER BY (customer_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.sellers (
            seller_id String, seller_zip_code_prefix UInt32,
            seller_city String, seller_state String
        ) ENGINE = MergeTree() ORDER BY (seller_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.products (
            product_id String, product_category_name Nullable(String),
            product_name_lenght Nullable(Float64),
            product_description_lenght Nullable(Float64),
            product_photos_qty Nullable(Float64),
            product_weight_g Nullable(Float64),
            product_length_cm Nullable(Float64),
            product_height_cm Nullable(Float64),
            product_width_cm Nullable(Float64)
        ) ENGINE = MergeTree() ORDER BY (product_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.category_translation (
            product_category_name String,
            product_category_name_english String
        ) ENGINE = MergeTree() ORDER BY (product_category_name)""",

        """CREATE TABLE IF NOT EXISTS dustinia.geolocation (
            geolocation_zip_code_prefix UInt32,
            geolocation_lat Float64, geolocation_lng Float64,
            geolocation_city String, geolocation_state String
        ) ENGINE = MergeTree() ORDER BY (geolocation_zip_code_prefix)""",

        """CREATE TABLE IF NOT EXISTS dustinia.review_sentiment (
            review_id String, order_id String, review_score UInt8,
            review_comment_message Nullable(String),
            sentiment_polarity Float64, sentiment_label String,
            vader_compound Float64, vader_label String
        ) ENGINE = MergeTree() ORDER BY (order_id, review_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.customer_rfm (
            customer_unique_id String, recency_days UInt32,
            frequency UInt32, monetary Float64,
            r_score UInt8, f_score UInt8, m_score UInt8,
            rfm_score Float64, segment String
        ) ENGINE = MergeTree() ORDER BY (customer_unique_id)""",

        """CREATE TABLE IF NOT EXISTS dustinia.review_prediction (
            order_id String, actual_score UInt8, predicted_score Float64,
            delivery_delay_days Float64, freight_value Float64,
            price Float64, payment_installments UInt32,
            product_category Nullable(String),
            seller_state Nullable(String), customer_state String
        ) ENGINE = MergeTree() ORDER BY (order_id)""",
    ]

    for sql in tables_sql:
        client.command(sql)
        logger.info("Table created successfully")

    client.close()
    logger.info("All tables created.")


# ============================================================
# TASK 2: LOAD CSV DATA
# ============================================================
def load_csv_to_clickhouse(table_name, csv_file, date_columns=None):
    """Generic CSV loader into ClickHouse."""
    client = get_client()
    filepath = os.path.join(DATA_DIR, csv_file)
    logger.info(f"Loading {filepath} into dustinia.{table_name}")

    # Truncate first for idempotency
    client.command(f"TRUNCATE TABLE IF EXISTS dustinia.{table_name}")

    df = pd.read_csv(filepath, low_memory=False)

    if date_columns:
        for col in date_columns:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce")

    # Replace NaN with None for nullable columns
    df = df.where(pd.notnull(df), None)

    # Insert in batches
    batch_size = 10000
    columns = list(df.columns)

    for i in range(0, len(df), batch_size):
        batch = df.iloc[i : i + batch_size]
        data = []
        for row in batch.itertuples(index=False, name=None):
            cleaned = []
            for val in row:
                # Convert pandas NaT to None for ClickHouse Nullable(DateTime)
                if isinstance(val, type(pd.NaT)) or (hasattr(val, 'isnull') and val is pd.NaT):
                    cleaned.append(None)
                elif isinstance(val, float) and pd.isna(val):
                    cleaned.append(None)
                else:
                    cleaned.append(val)
            data.append(cleaned)
        client.insert(f"dustinia.{table_name}", data, column_names=columns)
        logger.info(f"  Inserted batch {i // batch_size + 1} ({len(data)} rows)")

    count = client.command(f"SELECT count() FROM dustinia.{table_name}")
    logger.info(f"Total rows in {table_name}: {count}")
    client.close()


def load_orders():
    load_csv_to_clickhouse(
        "orders", "orders.csv",
        date_columns=[
            "order_purchase_timestamp", "order_approved_at",
            "order_delivered_carrier_date", "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    )

def load_order_reviews():
    load_csv_to_clickhouse(
        "order_reviews", "order_reviews.csv",
        date_columns=["review_creation_date", "review_answer_timestamp"],
    )

def load_order_items():
    load_csv_to_clickhouse(
        "order_items", "order_items.csv",
        date_columns=["shipping_limit_date"],
    )

def load_order_payments():
    load_csv_to_clickhouse("order_payments", "order_payments.csv")

def load_customers():
    load_csv_to_clickhouse("customers", "customers.csv")

def load_sellers():
    load_csv_to_clickhouse("sellers", "sellers.csv")

def load_products():
    load_csv_to_clickhouse("products", "products.csv")

def load_category_translation():
    load_csv_to_clickhouse("category_translation", "category_translation.csv")

def load_geolocation():
    load_csv_to_clickhouse("geolocation", "geolocation.csv")


# ============================================================
# TASK 3: CREATE MATERIALIZED VIEWS
# ============================================================
def create_materialized_views():
    client = get_client()

    views = {
        "mv_review_delivery": """
            CREATE TABLE IF NOT EXISTS dustinia.mv_review_delivery ENGINE = MergeTree() ORDER BY (order_id) AS
            SELECT o.order_id AS order_id, o.customer_id AS customer_id, o.order_status AS order_status,
                o.order_purchase_timestamp AS order_purchase_timestamp,
                o.order_delivered_customer_date AS order_delivered_customer_date,
                o.order_estimated_delivery_date AS order_estimated_delivery_date,
                r.review_id AS review_id, r.review_score AS review_score,
                r.review_comment_message AS review_comment_message,
                r.review_creation_date AS review_creation_date,
                c.customer_city AS customer_city, c.customer_state AS customer_state,
                dateDiff('day', o.order_purchase_timestamp,
                    coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date)) AS actual_delivery_days,
                dateDiff('day', o.order_estimated_delivery_date,
                    coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date)) AS delivery_delay_days,
                if(o.order_delivered_customer_date > o.order_estimated_delivery_date, 1, 0) AS is_late
            FROM dustinia.orders AS o
            INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
            INNER JOIN dustinia.customers AS c ON o.customer_id = c.customer_id
        """,
        "mv_seller_performance": """
            CREATE TABLE IF NOT EXISTS dustinia.mv_seller_performance ENGINE = MergeTree() ORDER BY (seller_id) AS
            SELECT oi.seller_id AS seller_id, s.seller_city AS seller_city, s.seller_state AS seller_state,
                count(DISTINCT oi.order_id) AS total_orders,
                avg(r.review_score) AS avg_review_score,
                countIf(r.review_score <= 2) AS bad_reviews,
                countIf(r.review_score >= 4) AS good_reviews,
                sum(oi.price) AS total_revenue, avg(oi.freight_value) AS avg_freight
            FROM dustinia.order_items AS oi
            INNER JOIN dustinia.order_reviews AS r ON oi.order_id = r.order_id
            INNER JOIN dustinia.sellers AS s ON oi.seller_id = s.seller_id
            GROUP BY oi.seller_id, s.seller_city, s.seller_state
        """,
        "mv_category_review": """
            CREATE TABLE IF NOT EXISTS dustinia.mv_category_review ENGINE = MergeTree() ORDER BY (category) AS
            SELECT coalesce(ct.product_category_name_english, p.product_category_name, 'unknown') AS category,
                count(DISTINCT oi.order_id) AS total_orders,
                avg(r.review_score) AS avg_review_score,
                countIf(r.review_score <= 2) AS bad_reviews,
                countIf(r.review_score >= 4) AS good_reviews,
                avg(oi.price) AS avg_price, avg(oi.freight_value) AS avg_freight
            FROM dustinia.order_items AS oi
            INNER JOIN dustinia.products AS p ON oi.product_id = p.product_id
            LEFT JOIN dustinia.category_translation AS ct ON p.product_category_name = ct.product_category_name
            INNER JOIN dustinia.order_reviews AS r ON oi.order_id = r.order_id
            GROUP BY category
        """,
        "mv_geographic_review": """
            CREATE TABLE IF NOT EXISTS dustinia.mv_geographic_review ENGINE = MergeTree() ORDER BY (customer_state, customer_city) AS
            SELECT c.customer_state AS customer_state, c.customer_city AS customer_city,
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
            GROUP BY c.customer_state, c.customer_city
        """,
        "mv_monthly_trend": """
            CREATE TABLE IF NOT EXISTS dustinia.mv_monthly_trend ENGINE = MergeTree() ORDER BY (month) AS
            SELECT toStartOfMonth(o.order_purchase_timestamp) AS month,
                count(DISTINCT o.order_id) AS total_orders,
                avg(r.review_score) AS avg_review_score,
                countIf(r.review_score = 5) AS score_5, countIf(r.review_score = 4) AS score_4,
                countIf(r.review_score = 3) AS score_3, countIf(r.review_score = 2) AS score_2,
                countIf(r.review_score = 1) AS score_1,
                avg(dateDiff('day', o.order_purchase_timestamp,
                    coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date))) AS avg_delivery_days,
                countIf(o.order_delivered_customer_date > o.order_estimated_delivery_date) AS late_deliveries
            FROM dustinia.orders AS o
            INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
            WHERE o.order_status = 'delivered'
            GROUP BY month ORDER BY month
        """,
    }

    for name, sql in views.items():
        client.command(f"DROP TABLE IF EXISTS dustinia.{name}")
        client.command(sql)
        count = client.command(f"SELECT count() FROM dustinia.{name}")
        logger.info(f"View {name} created with {count} rows")

    client.close()


# ============================================================
# TASK 4: SENTIMENT ANALYSIS
# ============================================================
def run_sentiment_analysis():
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

    client = get_client()
    client.command("TRUNCATE TABLE IF EXISTS dustinia.review_sentiment")

    analyzer = SentimentIntensityAnalyzer()

    reviews = client.query(
        "SELECT review_id, order_id, review_score, review_comment_message "
        "FROM dustinia.order_reviews WHERE review_comment_message IS NOT NULL "
        "AND review_comment_message != ''"
    )

    rows = []
    for row in reviews.result_rows:
        review_id, order_id, score, message = row
        msg = str(message) if message else ""

        # VADER sentiment
        vs = analyzer.polarity_scores(msg)
        vader_compound = vs["compound"]
        if vader_compound >= 0.05:
            vader_label = "positive"
        elif vader_compound <= -0.05:
            vader_label = "negative"
        else:
            vader_label = "neutral"

        # Simple polarity based on score mapping
        if score >= 4:
            sentiment_label = "positive"
            polarity = 0.5 + (score - 4) * 0.25
        elif score <= 2:
            sentiment_label = "negative"
            polarity = -0.5 - (2 - score) * 0.25
        else:
            sentiment_label = "neutral"
            polarity = 0.0

        rows.append([
            review_id, order_id, score, msg,
            polarity, sentiment_label, vader_compound, vader_label
        ])

        if len(rows) >= 5000:
            client.insert("dustinia.review_sentiment", rows, column_names=[
                "review_id", "order_id", "review_score", "review_comment_message",
                "sentiment_polarity", "sentiment_label", "vader_compound", "vader_label"
            ])
            rows = []

    if rows:
        client.insert("dustinia.review_sentiment", rows, column_names=[
            "review_id", "order_id", "review_score", "review_comment_message",
            "sentiment_polarity", "sentiment_label", "vader_compound", "vader_label"
        ])

    count = client.command("SELECT count() FROM dustinia.review_sentiment")
    logger.info(f"Sentiment analysis complete: {count} reviews analyzed")
    client.close()


# ============================================================
# TASK 5: RFM SEGMENTATION
# ============================================================
def run_rfm_segmentation():
    client = get_client()
    client.command("TRUNCATE TABLE IF EXISTS dustinia.customer_rfm")

    df = client.query_df("""
        SELECT c.customer_unique_id AS customer_unique_id,
            max(o.order_purchase_timestamp) AS last_purchase,
            count(DISTINCT o.order_id) AS frequency,
            sum(p.payment_value) AS monetary
        FROM dustinia.orders AS o
        INNER JOIN dustinia.customers AS c ON o.customer_id = c.customer_id
        INNER JOIN dustinia.order_payments AS p ON o.order_id = p.order_id
        WHERE o.order_status = 'delivered'
        GROUP BY c.customer_unique_id
    """)

    if df.empty:
        logger.warning("No data for RFM segmentation")
        client.close()
        return

    logger.info(f"RFM data loaded: {len(df)} customers")
    logger.info(f"Columns: {list(df.columns)}")

    reference_date = df["last_purchase"].max() + pd.Timedelta(days=1)
    df["recency_days"] = (reference_date - df["last_purchase"]).dt.days

    # Score 1-5 using rank-based percentiles (handles low cardinality)
    for col, score_col in [("recency_days", "r_score"), ("frequency", "f_score"), ("monetary", "m_score")]:
        ranks = df[col].rank(method="first", ascending=(col != "recency_days"))
        df[score_col] = pd.cut(ranks, bins=5, labels=[1, 2, 3, 4, 5], include_lowest=True).astype(int)

    df["rfm_score"] = (df["r_score"] + df["f_score"] + df["m_score"]) / 3.0

    def segment(row):
        r, f, m = row["r_score"], row["f_score"], row["m_score"]
        if r >= 4 and f >= 4 and m >= 4:
            return "Champions"
        elif r >= 3 and f >= 3 and m >= 3:
            return "Loyal Customers"
        elif r >= 4 and f <= 2:
            return "New Customers"
        elif r <= 2 and f >= 3:
            return "At Risk"
        elif r <= 2 and f <= 2:
            return "Lost"
        elif r >= 3 and m >= 4:
            return "Big Spenders"
        else:
            return "Regular"

    df["segment"] = df.apply(segment, axis=1)

    insert_df = df[["customer_unique_id", "recency_days", "frequency", "monetary",
                     "r_score", "f_score", "m_score", "rfm_score", "segment"]]

    data = [list(row) for row in insert_df.itertuples(index=False, name=None)]

    batch_size = 10000
    for i in range(0, len(data), batch_size):
        client.insert("dustinia.customer_rfm", data[i:i+batch_size],
                       column_names=list(insert_df.columns))

    count = client.command("SELECT count() FROM dustinia.customer_rfm")
    logger.info(f"RFM segmentation complete: {count} customers segmented")
    client.close()


# ============================================================
# TASK 6: PREDICTIVE MODEL
# ============================================================
def run_prediction_model():
    from sklearn.ensemble import GradientBoostingRegressor
    from sklearn.model_selection import train_test_split
    from sklearn.preprocessing import LabelEncoder
    import numpy as np

    client = get_client()
    client.command("TRUNCATE TABLE IF EXISTS dustinia.review_prediction")

    df = client.query_df("""
        SELECT o.order_id AS order_id, r.review_score AS review_score,
            dateDiff('day', o.order_estimated_delivery_date,
                coalesce(o.order_delivered_customer_date, o.order_estimated_delivery_date)) AS delivery_delay_days,
            oi.freight_value AS freight_value, oi.price AS price,
            pay.payment_installments AS payment_installments,
            coalesce(p.product_category_name, 'unknown') AS product_category,
            s.seller_state AS seller_state, c.customer_state AS customer_state
        FROM dustinia.orders AS o
        INNER JOIN dustinia.order_reviews AS r ON o.order_id = r.order_id
        INNER JOIN dustinia.order_items AS oi ON o.order_id = oi.order_id
        INNER JOIN dustinia.order_payments AS pay ON o.order_id = pay.order_id
        INNER JOIN dustinia.customers AS c ON o.customer_id = c.customer_id
        INNER JOIN dustinia.sellers AS s ON oi.seller_id = s.seller_id
        INNER JOIN dustinia.products AS p ON oi.product_id = p.product_id
        WHERE o.order_status = 'delivered'
    """)

    if df.empty:
        logger.warning("No data for prediction model")
        client.close()
        return

    logger.info(f"Prediction data loaded: {len(df)} rows, columns: {list(df.columns)}")
    df = df.drop_duplicates(subset=["order_id"])

    le_cat = LabelEncoder()
    le_ss = LabelEncoder()
    le_cs = LabelEncoder()
    df["cat_encoded"] = le_cat.fit_transform(df["product_category"].fillna("unknown"))
    df["ss_encoded"] = le_ss.fit_transform(df["seller_state"].fillna("unknown"))
    df["cs_encoded"] = le_cs.fit_transform(df["customer_state"].fillna("unknown"))

    features = ["delivery_delay_days", "freight_value", "price",
                 "payment_installments", "cat_encoded", "ss_encoded", "cs_encoded"]
    X = df[features].fillna(0).values
    y = df["review_score"].values

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    model = GradientBoostingRegressor(n_estimators=100, max_depth=5, random_state=42)
    model.fit(X_train, y_train)

    train_score = model.score(X_train, y_train)
    test_score = model.score(X_test, y_test)
    logger.info(f"Model R² — Train: {train_score:.4f}, Test: {test_score:.4f}")

    df["predicted_score"] = model.predict(X)
    df["predicted_score"] = np.clip(df["predicted_score"], 1, 5)

    insert_df = df[["order_id", "review_score", "predicted_score", "delivery_delay_days",
                     "freight_value", "price", "payment_installments",
                     "product_category", "seller_state", "customer_state"]]
    insert_df = insert_df.rename(columns={"review_score": "actual_score"})

    data = [list(row) for row in insert_df.itertuples(index=False, name=None)]

    batch_size = 10000
    cols = list(insert_df.columns)
    for i in range(0, len(data), batch_size):
        client.insert("dustinia.review_prediction", data[i:i+batch_size], column_names=cols)

    count = client.command("SELECT count() FROM dustinia.review_prediction")
    logger.info(f"Prediction complete: {count} orders predicted")

    # Log feature importances
    for feat, imp in sorted(zip(features, model.feature_importances_), key=lambda x: -x[1]):
        logger.info(f"  Feature importance: {feat} = {imp:.4f}")

    client.close()


# ============================================================
# TASK 7: DATA QUALITY CHECK
# ============================================================
def data_quality_check():
    client = get_client()
    checks = {
        "orders": 99000,
        "order_reviews": 99000,
        "order_items": 110000,
        "customers": 99000,
        "sellers": 3000,
        "products": 32000,
        "mv_review_delivery": 1000,
        "mv_seller_performance": 100,
        "review_sentiment": 100,
        "customer_rfm": 100,
    }

    all_passed = True
    for table, min_rows in checks.items():
        count = client.command(f"SELECT count() FROM dustinia.{table}")
        status = "✅ PASS" if count >= min_rows else "❌ FAIL"
        if count < min_rows:
            all_passed = False
        logger.info(f"  {table}: {count} rows {status} (min: {min_rows})")

    client.close()
    if not all_passed:
        raise ValueError("Data quality check failed!")
    logger.info("All data quality checks passed!")


# ============================================================
# DAG TASK DEFINITIONS
# ============================================================
t_create_tables = PythonOperator(task_id="create_tables", python_callable=create_tables, dag=dag)

t_load_orders = PythonOperator(task_id="load_orders", python_callable=load_orders, dag=dag)
t_load_reviews = PythonOperator(task_id="load_order_reviews", python_callable=load_order_reviews, dag=dag)
t_load_items = PythonOperator(task_id="load_order_items", python_callable=load_order_items, dag=dag)
t_load_payments = PythonOperator(task_id="load_order_payments", python_callable=load_order_payments, dag=dag)
t_load_customers = PythonOperator(task_id="load_customers", python_callable=load_customers, dag=dag)
t_load_sellers = PythonOperator(task_id="load_sellers", python_callable=load_sellers, dag=dag)
t_load_products = PythonOperator(task_id="load_products", python_callable=load_products, dag=dag)
t_load_categories = PythonOperator(task_id="load_categories", python_callable=load_category_translation, dag=dag)
t_load_geo = PythonOperator(task_id="load_geolocation", python_callable=load_geolocation, dag=dag)

t_create_views = PythonOperator(task_id="create_materialized_views", python_callable=create_materialized_views, dag=dag)

t_sentiment = PythonOperator(task_id="sentiment_analysis", python_callable=run_sentiment_analysis, dag=dag)
t_rfm = PythonOperator(task_id="rfm_segmentation", python_callable=run_rfm_segmentation, dag=dag)
t_predict = PythonOperator(task_id="prediction_model", python_callable=run_prediction_model, dag=dag)

t_quality = PythonOperator(task_id="data_quality_check", python_callable=data_quality_check, dag=dag)

# ============================================================
# DAG DEPENDENCIES
# ============================================================
load_tasks = [t_load_orders, t_load_reviews, t_load_items, t_load_payments,
              t_load_customers, t_load_sellers, t_load_products, t_load_categories, t_load_geo]

t_create_tables >> load_tasks
load_tasks >> t_create_views
t_create_views >> [t_sentiment, t_rfm, t_predict]
[t_sentiment, t_rfm, t_predict] >> t_quality
