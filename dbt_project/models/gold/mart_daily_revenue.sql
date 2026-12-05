{{ config(order_by=['order_date', 'product_category']) }}

SELECT
    order_date,
    product_category,
    original_currency,
    count() AS orders_count,
    sum(original_amount) AS total_original_amount,
    sum(amount_byn) AS total_revenue_byn
FROM {{ ref('fct_sales_byn') }}
GROUP BY
    order_date,
    product_category,
    original_currency
