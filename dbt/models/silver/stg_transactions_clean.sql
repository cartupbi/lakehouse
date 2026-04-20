-- models/silver/stg_transactions_clean.sql

{{
  config(
    materialized = 'view',
    schema       = 'silver',
  )
}}

SELECT
    transaction_id,
    user_id,
    user_name,
    user_tier,
    amount,
    currency,
    status,
    toDate(created_at)       AS transaction_date,
    toDateTime(created_at)   AS created_at,
    toDateTime(ingested_at)  AS ingested_at
FROM s3(
    'http://minio:9000/silver/db2/transactions_clean/transactions_clean_latest.parquet',
    '{{ env_var("AWS_ACCESS_KEY_ID") }}',
    '{{ env_var("AWS_SECRET_ACCESS_KEY") }}',
    'Parquet'
)
WHERE amount > 0
  AND transaction_id IS NOT NULL
