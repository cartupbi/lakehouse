"""
assets/bronze_assets.py
Extract raw data from both Postgres sources → MinIO bronze bucket as Parquet.
"""

import io
import json
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dagster import asset, Output, MetadataValue

BRONZE_BUCKET = "bronze"


def _extract_table(conn, table_name: str) -> pd.DataFrame:
    """Read an entire table from Postgres into a DataFrame."""
    return pd.read_sql(f"SELECT * FROM {table_name}", conn)


def _write_parquet_to_minio(client, df: pd.DataFrame, bucket: str, key: str):
    """Serialize DataFrame → Parquet → upload to MinIO."""
    buf = io.BytesIO()
    table = pa.Table.from_pandas(df)
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def _make_key(source: str, table: str) -> str:
    date = datetime.utcnow().strftime("%Y/%m/%d")
    ts   = datetime.utcnow().strftime("%H%M%S")
    return f"{source}/{table}/{date}/{table}_{ts}.parquet"


# ── DB1 bronze assets ──────────────────────────────────────────────

@asset(required_resource_keys={"source_db1", "minio"})
def bronze_db1_orders(context) -> Output:
    """Raw orders table from DB1 → bronze/db1/orders/"""
    conn   = context.resources.source_db1.get_connection()
    client = context.resources.minio.get_client()
    df     = _extract_table(conn, "orders")
    conn.close()
    key = _make_key("db1", "orders")
    _write_parquet_to_minio(client, df, BRONZE_BUCKET, key)
    return Output(
        value=key,
        metadata={
            "rows":    MetadataValue.int(len(df)),
            "columns": MetadataValue.int(len(df.columns)),
            "s3_key":  MetadataValue.text(f"s3://bronze/{key}"),
        },
    )


@asset(required_resource_keys={"source_db1", "minio"})
def bronze_db1_customers(context) -> Output:
    """Raw customers table from DB1 → bronze/db1/customers/"""
    conn   = context.resources.source_db1.get_connection()
    client = context.resources.minio.get_client()
    df     = _extract_table(conn, "customers")
    conn.close()
    key = _make_key("db1", "customers")
    _write_parquet_to_minio(client, df, BRONZE_BUCKET, key)
    return Output(value=key, metadata={"rows": MetadataValue.int(len(df))})


@asset(required_resource_keys={"source_db1", "minio"})
def bronze_db1_products(context) -> Output:
    """Raw products table from DB1 → bronze/db1/products/"""
    conn   = context.resources.source_db1.get_connection()
    client = context.resources.minio.get_client()
    df     = _extract_table(conn, "products")
    conn.close()
    key = _make_key("db1", "products")
    _write_parquet_to_minio(client, df, BRONZE_BUCKET, key)
    return Output(value=key, metadata={"rows": MetadataValue.int(len(df))})


# ── DB2 bronze assets ──────────────────────────────────────────────

@asset(required_resource_keys={"source_db2", "minio"})
def bronze_db2_transactions(context) -> Output:
    """Raw transactions table from DB2 → bronze/db2/transactions/"""
    conn   = context.resources.source_db2.get_connection()
    client = context.resources.minio.get_client()
    df     = _extract_table(conn, "transactions")
    conn.close()
    key = _make_key("db2", "transactions")
    _write_parquet_to_minio(client, df, BRONZE_BUCKET, key)
    return Output(value=key, metadata={"rows": MetadataValue.int(len(df))})


@asset(required_resource_keys={"source_db2", "minio"})
def bronze_db2_users(context) -> Output:
    """Raw users table from DB2 → bronze/db2/users/"""
    conn   = context.resources.source_db2.get_connection()
    client = context.resources.minio.get_client()
    df     = _extract_table(conn, "users")
    conn.close()
    key = _make_key("db2", "users")
    _write_parquet_to_minio(client, df, BRONZE_BUCKET, key)
    return Output(value=key, metadata={"rows": MetadataValue.int(len(df))})
