INSERT INTO mart_crypto_ohlcv_5m (
    market_code,
    candle_time,
    open,
    high,
    low,
    close,
    volume,
    trade_count,
    created_at,
    updated_at
)
SELECT
    market_code,

    DATE_BIN(
        INTERVAL '5 minutes',
        candle_time,
        TIMESTAMPTZ '2000-01-01 00:00:00+00'
    ) AS candle_time,

    (ARRAY_AGG(open ORDER BY candle_time))[1] AS open,
    MAX(high) AS high,
    MIN(low) AS low,
    (ARRAY_AGG(close ORDER BY candle_time DESC))[1] AS close,

    SUM(volume) AS volume,
    SUM(trade_count) AS trade_count,

    NOW(),
    NOW()

FROM mart_crypto_ohlcv_1m

GROUP BY
    market_code,
    DATE_BIN(
        INTERVAL '5 minutes',
        candle_time,
        TIMESTAMPTZ '2000-01-01 00:00:00+00'
    )

ON CONFLICT (market_code, candle_time)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    updated_at = NOW();