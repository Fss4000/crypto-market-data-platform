
INSERT INTO mart_crypto_ohlcv_5m (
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

    -- 1분봉 중 하나라도 체결 건수를 모르면 NULL
    CASE
        WHEN COUNT(trade_count) = COUNT(*)
        THEN SUM(trade_count)
        ELSE NULL
    END AS trade_count,

    -- 1분봉 데이터 출처를 기반으로 5분봉 출처 결정
    CASE
        WHEN BOOL_AND(data_source = 'WEBSOCKET')
            THEN 'WEBSOCKET'
        WHEN BOOL_AND(data_source = 'REST')
            THEN 'REST'
        WHEN BOOL_OR(data_source = 'LEGACY')
            THEN 'LEGACY'
        ELSE 'REST, WEBSOCKET'
    END AS data_source,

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
--중복되지않은 경계에 있는 1분봉이 5개 모두 존재하는지 확인
HAVING
    COUNT(*) = 5
    AND COUNT(DISTINCT candle_time) = 5
    AND BOOL_AND(
        candle_time = DATE_BIN(
            INTERVAL '1 minute',
            candle_time,
            TIMESTAMPTZ '2000-01-01 00:00:00+00'
        )
    )
ON CONFLICT (market_code, candle_time)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    data_source = EXCLUDED.data_source,
    updated_at = NOW()

-- REST로 직접 보정된 5분봉은 보호
WHERE mart_crypto_ohlcv_5m.data_source != 'REST';
