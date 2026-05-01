{{ config(materialized='view') }}

WITH source AS (
  SELECT
    symbol,
    TRY_CAST(current_price AS DOUBLE) AS current_price_dbl,
    market_timestamp
  FROM STOCKS_MDS.STOCKS_MDS_COMMON.silver_clean_stock_quotes
  WHERE TRY_CAST(current_price AS DOUBLE) IS NOT NULL
),

ranked_data AS (
  SELECT
    symbol,
    current_price_dbl,
    market_timestamp,
    ROW_NUMBER() OVER (
      PARTITION BY symbol
      ORDER BY market_timestamp DESC
    ) AS rn
  FROM source
),

latest_prices AS (
  SELECT
    symbol,
    current_price_dbl AS avg_price
  FROM ranked_data
  WHERE rn = 1   -- ✅ only one row per symbol
),

all_time_volatility AS (
  SELECT
    symbol,
    STDDEV_POP(current_price_dbl) AS volatility,
    STDDEV_POP(current_price_dbl) / NULLIF(AVG(current_price_dbl), 0) AS relative_volatility
  FROM source
  GROUP BY symbol
)

SELECT
  lp.symbol,
  lp.avg_price,
  v.volatility,
  v.relative_volatility
FROM latest_prices lp
JOIN all_time_volatility v 
  ON lp.symbol = v.symbol
ORDER BY lp.symbol