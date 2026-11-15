
CREATE TABLE IF NOT EXISTS stg_crypto_trade (
    market_code TEXT NOT NULL,
    sequential_id BIGINT NOT NULL,

    trade_timestamp BIGINT NOT NULL,
    trade_datetime TIMESTAMPTZ NOT NULL,

    trade_price NUMERIC(30, 12) NOT NULL,
    trade_volume NUMERIC(30, 12) NOT NULL,

    ask_bid VARCHAR(3) NOT NULL,

    collected_at TIMESTAMPTZ NOT NULL,
    transformed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (market_code, sequential_id),

    CONSTRAINT chk_stg_trade_price
        CHECK (trade_price > 0),

    CONSTRAINT chk_stg_trade_volume
        CHECK (trade_volume > 0),

    CONSTRAINT chk_stg_ask_bid
        CHECK (ask_bid IN ('BID', 'ASK'))
);
