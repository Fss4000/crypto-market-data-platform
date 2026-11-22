CREATE TABLE IF NOT EXISTS candle_correction_log (
    correction_id BIGSERIAL PRIMARY KEY,

    market_code TEXT NOT NULL,
    candle_unit SMALLINT NOT NULL,
    candle_time TIMESTAMPTZ NOT NULL,

    -- 보정 전 값
    old_open NUMERIC(30, 12),
    old_high NUMERIC(30, 12),
    old_low NUMERIC(30, 12),
    old_close NUMERIC(30, 12),
    old_volume NUMERIC(30, 12),

    -- 보정 후 값
    new_open NUMERIC(30, 12) NOT NULL,
    new_high NUMERIC(30, 12) NOT NULL,
    new_low NUMERIC(30, 12) NOT NULL,
    new_close NUMERIC(30, 12) NOT NULL,
    new_volume NUMERIC(30, 12) NOT NULL,

    correction_reason TEXT NOT NULL,
    corrected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_correction_unit
        CHECK (candle_unit IN (1, 5))
);

CREATE INDEX IF NOT EXISTS idx_correction_log_market_time
ON candle_correction_log (
    market_code,
    candle_unit,
    candle_time
);