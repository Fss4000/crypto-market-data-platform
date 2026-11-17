CREATE TABLE IF NOT EXISTS etl_watermark (
    pipeline_name VARCHAR(100) NOT NULL,
    market_code VARCHAR(20) NOT NULL,
    last_sequential_id BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (pipeline_name, market_code)
);