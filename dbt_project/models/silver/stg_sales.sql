SELECT
    transaction_id,
    transaction_ts,
    toDate(transaction_ts) AS order_date,
    store_id,
    product_category,
    currency,
    amount
FROM {{ source('bronze', 'bronze_sales') }} FINAL
