CREATE TABLE IF NOT EXISTS mart_crypto_ohlcv_5m (
    market_code TEXT NOT NULL,
    candle_time TIMESTAMPTZ NOT NULL,

    open NUMERIC(30, 12) NOT NULL,
    high NUMERIC(30, 12) NOT NULL,
    low NUMERIC(30, 12) NOT NULL,
    close NUMERIC(30, 12) NOT NULL,
    volume NUMERIC(30, 12) NOT NULL,

    trade_count BIGINT NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (market_code, candle_time),

    CONSTRAINT chk_ohlcv_5m_price
        CHECK (
            high >= low
            AND high >= open
            AND high >= close
            AND low <= open
            AND low <= close
        ),

    CONSTRAINT chk_ohlcv_5m_volume
        CHECK (volume >= 0),

    CONSTRAINT chk_ohlcv_5m_trade_count
        CHECK (trade_count > 0)
);