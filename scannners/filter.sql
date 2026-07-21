-- SQL for finding stocks that are in a squeeze condition based on the 20-day range and 
--the historical 6-month minimum range.
WITH constants AS (
    -- 1. Define target date once
    SELECT '2026-06-20' AS target_date
),
ordered_dates AS (
    -- 2. Pull only the required 150 trading days
    SELECT DISTINCT trade_date
    FROM bhavcopy, constants
    WHERE trade_date <= constants.target_date
    ORDER BY trade_date DESC
    LIMIT 150 
),
raw_windows AS (
    -- 3. Calculate the raw high and low windows ONCE each
    SELECT
        b.trade_date,
        b.symbol,
        b.close_price,
        MAX(b.high_price) OVER (
            PARTITION BY b.symbol
            ORDER BY b.trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS max_high20,
        MIN(b.low_price) OVER (
            PARTITION BY b.symbol
            ORDER BY b.trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS min_low20
    FROM bhavcopy b
    JOIN ordered_dates od ON b.trade_date = od.trade_date
),
ranges AS (
    -- 4. Clean math using the pre-calculated aliases
    SELECT
        trade_date,
        symbol,
        close_price,
        (max_high20 - min_low20) / min_low20 AS range20
    FROM raw_windows
),
squeezes AS (
    -- 5. Calculate the historical 6-month minimum squeeze
    SELECT
        *,
        MIN(range20) OVER (
            PARTITION BY symbol
            ORDER BY trade_date
            ROWS BETWEEN 125 PRECEDING AND CURRENT ROW
        ) AS min_range126
    FROM ranges
)
-- 6. Final output filtered for your target date
SELECT
    DISTINCT
    s.symbol
FROM squeezes s
CROSS JOIN constants c
WHERE s.range20 <= s.min_range126 * 1.05
AND s.trade_date >= "2026-06-01"
ORDER BY s.range20;