"""
assets/silver_assets.py
Clean, deduplicate, and join bronze Parquet files → silver bucket.
Uses DuckDB to query MinIO directly (zero data movement).
"""

import io
import duckdb
import pyarrow.parquet as pq
from dagster import asset, Output, MetadataValue

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"


def _duckdb_con(minio_resource):
    """Return a DuckDB connection pre-configured for MinIO S3."""
    con = duckdb.connect()
    endpoint = minio_resource.endpoint_url.replace("http://", "")
    con.execute(f"""
        INSTALL httpfs;
        LOAD httpfs;
        SET s3_region='us-east-1';
        SET s3_endpoint='{endpoint}';
        SET s3_access_key_id='{minio_resource.access_key}';
        SET s3_secret_access_key='{minio_resource.secret_key}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


def _write_silver(client, df, bucket, key):
    import pyarrow as pa
    buf = io.BytesIO()
    table = pa.Table.from_pandas(df)
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


@asset(
    deps=["bronze_db1_orders", "bronze_db1_customers"],
    required_resource_keys={"minio"},
)
def silver_orders_enriched(context) -> Output:
    """
    Join orders + customers from bronze → silver.
    Drops nulls, casts types, adds ingestion timestamp.
    """
    con    = _duckdb_con(context.resources.minio)
    client = context.resources.minio.get_client()

    df = con.execute("""
        SELECT
            o.*,
            c.email        AS customer_email,
            c.country      AS customer_country,
            c.segment      AS customer_segment,
            current_timestamp AS ingested_at
        FROM read_parquet('s3://bronze/db1/orders/**/*.parquet')  o
        LEFT JOIN
             read_parquet('s3://bronze/db1/customers/**/*.parquet') c
          ON o.customer_id = c.id
        WHERE o.order_id IS NOT NULL
    """).df()

    key = "db1/orders_enriched/orders_enriched_latest.parquet"
    _write_silver(client, df, SILVER_BUCKET, key)
    return Output(
        value=key,
        metadata={"rows": MetadataValue.int(len(df))},
    )


@asset(
    deps=["bronze_db2_transactions", "bronze_db2_users"],
    required_resource_keys={"minio"},
)
def silver_transactions_clean(context) -> Output:
    """
    Clean transactions: remove duplicates, standardise amounts,
    attach user metadata.
    """
    con    = _duckdb_con(context.resources.minio)
    client = context.resources.minio.get_client()

    df = con.execute("""
        SELECT
            t.transaction_id,
            t.user_id,
            t.amount::DOUBLE          AS amount,
            t.currency,
            t.status,
            t.created_at::TIMESTAMP   AS created_at,
            u.name                    AS user_name,
            u.tier                    AS user_tier,
            current_timestamp         AS ingested_at
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY created_at DESC) AS rn
            FROM read_parquet('s3://bronze/db2/transactions/**/*.parquet')
        ) t
        JOIN read_parquet('s3://bronze/db2/users/**/*.parquet') u
          ON t.user_id = u.id
        WHERE t.rn = 1
          AND t.amount > 0
    """).df()

    key = "db2/transactions_clean/transactions_clean_latest.parquet"
    _write_silver(client, df, SILVER_BUCKET, key)
    return Output(value=key, metadata={"rows": MetadataValue.int(len(df))})
