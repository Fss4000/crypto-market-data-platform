
INSERT INTO mart_crypto_ohlcv_1m (
    market_code,
    candle_time,
    open,
    high,
    low,
    close,
    volume,
    trade_count,
    data_source,
    created_at,
    updated_at
)
SELECT
    market_code,
    DATE_TRUNC('minute', trade_datetime) AS candle_time,

    (ARRAY_AGG(trade_price ORDER BY trade_datetime, sequential_id))[1] AS open,
    MAX(trade_price) AS high,
    MIN(trade_price) AS low,
    (ARRAY_AGG(trade_price ORDER BY trade_datetime DESC, sequential_id DESC))[1] AS close,

    SUM(trade_volume) AS volume,
    COUNT(*) AS trade_count,

    'WEBSOCKET' AS data_source,

    NOW(),
    NOW()

FROM stg_crypto_trade

GROUP BY
    market_code,
    DATE_TRUNC('minute', trade_datetime)

ON CONFLICT (market_code, candle_time)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    data_source = 'WEBSOCKET',
    updated_at = NOW()

-- REST로 보정된 데이터는 WebSocket 집계로 덮어쓰지 않음
WHERE mart_crypto_ohlcv_1m.data_source != 'REST';
