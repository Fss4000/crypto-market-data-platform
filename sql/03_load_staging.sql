
INSERT INTO stg_crypto_trade (
    market_code,
    sequential_id,
    trade_timestamp,
    trade_datetime,
    trade_price,
    trade_volume,
    ask_bid,
    collected_at,
    transformed_at
)
SELECT
    market_code,
    sequential_id,
    trade_timestamp,
    TO_TIMESTAMP(trade_timestamp / 1000.0),
    trade_price,
    trade_volume,
    ask_bid,
    collected_at,
    NOW()
FROM raw_crypto_trade
ON CONFLICT (market_code, sequential_id)
DO NOTHING;
