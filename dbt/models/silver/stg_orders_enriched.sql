-- models/silver/stg_orders_enriched.sql
-- Reads the latest Parquet snapshot from MinIO silver bucket
-- via ClickHouse's built-in S3 table function.
-- Materialized as a view so it always reflects the latest file.

{{
  config(
    materialized = 'view',
    schema       = 'silver',
  )
}}

SELECT
    order_id,
    customer_id,
    customer_email,
    customer_country,
    customer_segment,
    total_amount,
    status,
    toDate(created_at)       AS order_date,
    toDateTime(created_at)   AS created_at,
    toDateTime(ingested_at)  AS ingested_at
FROM s3(
    'http://minio:9000/silver/db1/orders_enriched/orders_enriched_latest.parquet',
    '{{ env_var("AWS_ACCESS_KEY_ID") }}',
    '{{ env_var("AWS_SECRET_ACCESS_KEY") }}',
    'Parquet'
)
WHERE order_id IS NOT NULL
  AND status IN ('completed', 'shipped', 'processing')
