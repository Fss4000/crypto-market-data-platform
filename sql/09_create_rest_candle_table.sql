
CREATE TABLE IF NOT EXISTS raw_upbit_candle (
    market_code TEXT NOT NULL,
    candle_unit SMALLINT NOT NULL,
    candle_time TIMESTAMPTZ NOT NULL,

    opening_price NUMERIC(30, 12) NOT NULL,
    high_price NUMERIC(30, 12) NOT NULL,
    low_price NUMERIC(30, 12) NOT NULL,
    trade_price NUMERIC(30, 12) NOT NULL,

    candle_acc_trade_volume NUMERIC(30, 12) NOT NULL,
    candle_acc_trade_price NUMERIC(30, 12) NOT NULL,

    candle_timestamp BIGINT NOT NULL,
    raw_payload JSONB NOT NULL,
    collected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (market_code, candle_unit, candle_time),

    CONSTRAINT chk_candle_unit
        CHECK (candle_unit IN (1, 5)),

    CONSTRAINT chk_candle_ohlc
        CHECK (
            high_price >= opening_price
            AND high_price >= trade_price
            AND low_price <= opening_price
            AND low_price <= trade_price
            AND high_price >= low_price
        ),

    CONSTRAINT chk_candle_volume
        CHECK (candle_acc_trade_volume >= 0),

    CONSTRAINT chk_candle_trade_price
        CHECK (candle_acc_trade_price >= 0)
);

CREATE INDEX IF NOT EXISTS idx_raw_upbit_candle_time
ON raw_upbit_candle (
    market_code,
    candle_unit,
    candle_time DESC
);
