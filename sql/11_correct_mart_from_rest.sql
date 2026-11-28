
BEGIN;

-- =====================================================
-- 1. 1분봉: 기존 데이터 보정 이력 저장
-- =====================================================

INSERT INTO candle_correction_log (
    market_code, candle_unit, candle_time,
    old_open, old_high, old_low, old_close, old_volume,
    new_open, new_high, new_low, new_close, new_volume,
    correction_reason
)
SELECT
    r.market_code,
    1,
    r.candle_time,
    m.open, m.high, m.low, m.close, m.volume,
    r.opening_price, r.high_price, r.low_price,
    r.trade_price, r.candle_acc_trade_volume,
    'REST_VALUE_CORRECTION'
FROM raw_upbit_candle r
JOIN mart_crypto_ohlcv_1m m
    ON r.market_code = m.market_code
    AND r.candle_time = m.candle_time
WHERE r.candle_unit = 1
  AND r.candle_time + INTERVAL '1 minute' <= NOW()
  AND (
      m.open IS DISTINCT FROM r.opening_price
      OR m.high IS DISTINCT FROM r.high_price
      OR m.low IS DISTINCT FROM r.low_price
      OR m.close IS DISTINCT FROM r.trade_price
      OR m.volume IS DISTINCT FROM r.candle_acc_trade_volume
  );


-- 신규 1분봉 이력 저장
INSERT INTO candle_correction_log (
    market_code, candle_unit, candle_time,
    new_open, new_high, new_low, new_close, new_volume,
    correction_reason
)
SELECT
    r.market_code,
    1,
    r.candle_time,
    r.opening_price, r.high_price, r.low_price,
    r.trade_price, r.candle_acc_trade_volume,
    'REST_NEW_CANDLE'
FROM raw_upbit_candle r
LEFT JOIN mart_crypto_ohlcv_1m m
    ON r.market_code = m.market_code
    AND r.candle_time = m.candle_time
WHERE r.candle_unit = 1
  AND r.candle_time + INTERVAL '1 minute' <= NOW()
  AND m.market_code IS NULL;


-- =====================================================
-- 2. 5분봉: 기존 데이터 보정 이력 저장
-- =====================================================

INSERT INTO candle_correction_log (
    market_code, candle_unit, candle_time,
    old_open, old_high, old_low, old_close, old_volume,
    new_open, new_high, new_low, new_close, new_volume,
    correction_reason
)
SELECT
    r.market_code,
    5,
    r.candle_time,
    m.open, m.high, m.low, m.close, m.volume,
    r.opening_price, r.high_price, r.low_price,
    r.trade_price, r.candle_acc_trade_volume,
    'REST_VALUE_CORRECTION'
FROM raw_upbit_candle r
JOIN mart_crypto_ohlcv_5m m
    ON r.market_code = m.market_code
    AND r.candle_time = m.candle_time
WHERE r.candle_unit = 5
  AND r.candle_time + INTERVAL '5 minutes' <= NOW()
  AND (
      m.open IS DISTINCT FROM r.opening_price
      OR m.high IS DISTINCT FROM r.high_price
      OR m.low IS DISTINCT FROM r.low_price
      OR m.close IS DISTINCT FROM r.trade_price
      OR m.volume IS DISTINCT FROM r.candle_acc_trade_volume
  );


-- 신규 5분봉 이력 저장
INSERT INTO candle_correction_log (
    market_code, candle_unit, candle_time,
    new_open, new_high, new_low, new_close, new_volume,
    correction_reason
)
SELECT
    r.market_code,
    5,
    r.candle_time,
    r.opening_price, r.high_price, r.low_price,
    r.trade_price, r.candle_acc_trade_volume,
    'REST_NEW_CANDLE'
FROM raw_upbit_candle r
LEFT JOIN mart_crypto_ohlcv_5m m
    ON r.market_code = m.market_code
    AND r.candle_time = m.candle_time
WHERE r.candle_unit = 5
  AND r.candle_time + INTERVAL '5 minutes' <= NOW()
  AND m.market_code IS NULL;


-- =====================================================
-- 3. 1분봉 MART REST INSERT / UPDATE
-- =====================================================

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
    candle_time,
    opening_price,
    high_price,
    low_price,
    trade_price,
    candle_acc_trade_volume,
    NULL,
    'REST',
    NOW(),
    NOW()
FROM raw_upbit_candle
WHERE candle_unit = 1
  AND candle_time + INTERVAL '1 minute' <= NOW()

ON CONFLICT (market_code, candle_time)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trade_count = NULL,
    data_source = 'REST',
    updated_at = NOW()
WHERE
    mart_crypto_ohlcv_1m.open IS DISTINCT FROM EXCLUDED.open
    OR mart_crypto_ohlcv_1m.high IS DISTINCT FROM EXCLUDED.high
    OR mart_crypto_ohlcv_1m.low IS DISTINCT FROM EXCLUDED.low
    OR mart_crypto_ohlcv_1m.close IS DISTINCT FROM EXCLUDED.close
    OR mart_crypto_ohlcv_1m.volume IS DISTINCT FROM EXCLUDED.volume
    OR mart_crypto_ohlcv_1m.trade_count IS NOT NULL
    OR mart_crypto_ohlcv_1m.data_source IS DISTINCT FROM 'REST';


-- =====================================================
-- 4. 5분봉 MART REST INSERT / UPDATE
-- =====================================================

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
    candle_time,
    opening_price,
    high_price,
    low_price,
    trade_price,
    candle_acc_trade_volume,
    NULL,
    'REST',
    NOW(),
    NOW()
FROM raw_upbit_candle
WHERE candle_unit = 5
  AND candle_time + INTERVAL '5 minutes' <= NOW()

ON CONFLICT (market_code, candle_time)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trade_count = NULL,
    data_source = 'REST',
    updated_at = NOW()
WHERE
    mart_crypto_ohlcv_5m.open IS DISTINCT FROM EXCLUDED.open
    OR mart_crypto_ohlcv_5m.high IS DISTINCT FROM EXCLUDED.high
    OR mart_crypto_ohlcv_5m.low IS DISTINCT FROM EXCLUDED.low
    OR mart_crypto_ohlcv_5m.close IS DISTINCT FROM EXCLUDED.close
    OR mart_crypto_ohlcv_5m.volume IS DISTINCT FROM EXCLUDED.volume
    OR mart_crypto_ohlcv_5m.trade_count IS NOT NULL
    OR mart_crypto_ohlcv_5m.data_source IS DISTINCT FROM 'REST';


COMMIT;
