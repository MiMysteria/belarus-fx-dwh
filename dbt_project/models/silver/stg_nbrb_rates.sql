WITH clean_rates AS (
    SELECT
        rate_date,
        cur_abbreviation AS currency,
        CAST(cur_official_rate / cur_scale AS Decimal(18, 6)) AS rate_to_byn
    FROM {{ source('bronze', 'bronze_nbrb_rates') }} FINAL
),

byn_base AS (
    SELECT DISTINCT
        rate_date,
        'BYN' AS currency,
        CAST(1.0 AS Decimal(18, 6)) AS rate_to_byn
    FROM clean_rates
)

SELECT * FROM clean_rates
UNION ALL
SELECT * FROM byn_base
