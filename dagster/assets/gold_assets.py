"""
assets/gold_assets.py
Aggregate silver data → ClickHouse warehouse tables (gold layer).
"""

import duckdb
from dagster import asset, Output, MetadataValue


def _duckdb_con(minio_resource):
    con = duckdb.connect()
    endpoint = minio_resource.endpoint_url.replace("http://", "")
    con.execute(f"""
        INSTALL httpfs; LOAD httpfs;
        SET s3_region='us-east-1';
        SET s3_endpoint='{endpoint}';
        SET s3_access_key_id='{minio_resource.access_key}';
        SET s3_secret_access_key='{minio_resource.secret_key}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


def _ensure_table(ch, ddl: str):
    ch.command(ddl)


@asset(
    deps=["silver_orders_enriched"],
    required_resource_keys={"minio", "clickhouse"},
)
def gold_daily_sales(context) -> Output:
    """
    Daily sales summary → ClickHouse table: gold_daily_sales
    Superset can build bar/line charts directly from this.
    """
    con = _duckdb_con(context.resources.minio)
    ch  = context.resources.clickhouse.get_client()

    _ensure_table(ch, """
        CREATE TABLE IF NOT EXISTS gold_daily_sales (
            sale_date        Date,
            customer_country LowCardinality(String),
            customer_segment LowCardinality(String),
            total_orders     UInt32,
            total_revenue    Float64,
            avg_order_value  Float64,
            updated_at       DateTime DEFAULT now()
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (sale_date, customer_country, customer_segment)
    """)

    df = con.execute("""
        SELECT
            toDate(created_at)    AS sale_date,
            customer_country,
            customer_segment,
            COUNT(*)              AS total_orders,
            SUM(total_amount)     AS total_revenue,
            AVG(total_amount)     AS avg_order_value
        FROM read_parquet('s3://silver/db1/orders_enriched/*.parquet')
        GROUP BY 1, 2, 3
        ORDER BY 1
    """).df()

    ch.insert_df("gold_daily_sales", df)
    return Output(
        value="gold_daily_sales",
        metadata={"rows_inserted": MetadataValue.int(len(df))},
    )


@asset(
    deps=["silver_transactions_clean"],
    required_resource_keys={"minio", "clickhouse"},
)
def gold_transaction_summary(context) -> Output:
    """
    Per-user transaction summary → ClickHouse table: gold_transaction_summary
    """
    con = _duckdb_con(context.resources.minio)
    ch  = context.resources.clickhouse.get_client()

    _ensure_table(ch, """
        CREATE TABLE IF NOT EXISTS gold_transaction_summary (
            user_id       UInt64,
            user_tier     LowCardinality(String),
            total_txns    UInt32,
            total_spent   Float64,
            avg_txn_value Float64,
            first_txn_at  DateTime,
            last_txn_at   DateTime,
            updated_at    DateTime DEFAULT now()
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (user_id, user_tier)
    """)

    df = con.execute("""
        SELECT
            user_id,
            user_tier,
            COUNT(*)           AS total_txns,
            SUM(amount)        AS total_spent,
            AVG(amount)        AS avg_txn_value,
            MIN(created_at)    AS first_txn_at,
            MAX(created_at)    AS last_txn_at
        FROM read_parquet('s3://silver/db2/transactions_clean/*.parquet')
        WHERE status = 'completed'
        GROUP BY 1, 2
    """).df()

    ch.insert_df("gold_transaction_summary", df)
    return Output(value="gold_transaction_summary", metadata={"rows_inserted": MetadataValue.int(len(df))})
