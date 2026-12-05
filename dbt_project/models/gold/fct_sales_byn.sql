{{ config(order_by=['order_date', 'transaction_id']) }}

SELECT
    s.transaction_id,
    s.transaction_ts,
    s.order_date,
    s.store_id,
    s.product_category,
    s.currency AS original_currency,
    s.amount AS original_amount,
    r.rate_to_byn,
    CAST(s.amount * r.rate_to_byn AS Decimal(18, 2)) AS amount_byn
FROM {{ ref('stg_sales') }} AS s
LEFT JOIN {{ ref('stg_nbrb_rates') }} AS r
    ON s.order_date = r.rate_date
   AND s.currency = r.currency
