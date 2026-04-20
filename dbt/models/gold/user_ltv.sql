-- models/gold/user_ltv.sql
-- User lifetime value summary → used by Superset customer analytics

{{
  config(
    materialized = 'table',
    schema       = 'gold',
    engine       = 'ReplacingMergeTree()',
    order_by     = '(user_id)',
  )
}}

SELECT
    user_id,
    user_name,
    user_tier,
    count()                                          AS total_transactions,
    sumIf(amount, status = 'completed')              AS lifetime_value,
    avgIf(amount, status = 'completed')              AS avg_transaction_value,
    countIf(status = 'completed')                    AS completed_transactions,
    min(transaction_date)                            AS first_transaction_date,
    max(transaction_date)                            AS last_transaction_date,
    dateDiff('day', min(transaction_date), today())  AS days_since_first_purchase,
    now()                                            AS updated_at
FROM {{ ref('stg_transactions_clean') }}
GROUP BY
    user_id,
    user_name,
    user_tier
