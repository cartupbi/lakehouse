-- models/gold/daily_revenue.sql
-- Aggregates orders by day + segment → used by Superset revenue dashboards

{{
  config(
    materialized  = 'table',
    schema        = 'gold',
    engine        = 'ReplacingMergeTree()',
    order_by      = '(order_date, customer_country, customer_segment)',
  )
}}

SELECT
    order_date,
    customer_country,
    customer_segment,
    countIf(status = 'completed')           AS completed_orders,
    count()                                 AS total_orders,
    sumIf(total_amount, status='completed') AS revenue,
    avg(total_amount)                       AS avg_order_value,
    now()                                   AS updated_at
FROM {{ ref('stg_orders_enriched') }}
GROUP BY
    order_date,
    customer_country,
    customer_segment
