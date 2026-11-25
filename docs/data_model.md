# Data Model

## 1. Overview

This project collects cryptocurrency trade data from the Upbit WebSocket API
and builds 1-minute and 5-minute OHLCV marts.

Upbit REST candle data is collected separately and used to reconcile
the MART tables.

### Data Flow

```text
Upbit WebSocket
      |
      v
RAW: raw_crypto_trade
      |
      v
STAGING: stg_crypto_trade
      |
      v
MART: mart_crypto_ohlcv_1m
      |
      v
MART: mart_crypto_ohlcv_5m

Upbit REST API
      |
      v
RAW: raw_upbit_candle
      |
      v
MART Reconciliation
      |
      +--> mart_crypto_ohlcv_1m
      |
      +--> mart_crypto_ohlcv_5m
      |
      v
candle_correction_log

## 2. Table Design

### 2.1 RAW Layer

#### raw_crypto_trade

Stores original trade events received from the Upbit WebSocket API.

| Column | Description |
|---|---|
| market_code | Market identifier (e.g. KRW-BTC) |
| sequential_id | Unique trade identifier within a market |
| trade_timestamp | Trade timestamp in milliseconds |
| trade_date | Trade date |
| trade_time | Trade time |
| trade_price | Execution price |
| trade_volume | Executed volume |
| ask_bid | Trade side (BID or ASK) |
| raw_payload | Original WebSocket JSON payload |
| collected_at | Timestamp when the collector received the data |

Primary Key: (market_code, sequential_id)

#### raw_upbit_candle

Stores candle data collected from the Upbit REST API.

| Column | Description |
|---|---|
| market_code | Market identifier |
| candle_unit | Candle interval (1 or 5 minutes) |
| candle_time | Candle start time |
| opening_price | Opening price |
| high_price | Highest price |
| low_price | Lowest price |
| trade_price | Closing price |
| candle_acc_trade_volume | Accumulated trade volume |
| candle_acc_trade_price | Accumulated trade value |
| candle_timestamp | Candle timestamp |
| raw_payload | Original REST JSON payload |
| collected_at | Timestamp when the collector received the data |

Primary Key: (market_code, candle_unit, candle_time)

### 2.2 STAGING Layer

#### stg_crypto_trade

Stores transformed trade records for downstream aggregation.

| Column | Description |
|---|---|
| market_code | Market identifier |
| sequential_id | Unique trade identifier |
| trade_timestamp | Original trade timestamp in milliseconds |
| trade_datetime | Converted trade timestamp |
| trade_price | Execution price |
| trade_volume | Executed volume |
| ask_bid | Trade side |
| collected_at | Original collection timestamp |
| transformed_at | Transformation timestamp |

Primary Key: (market_code, sequential_id)

### 2.3 MART Layer

#### mart_crypto_ohlcv_1m

Stores 1-minute OHLCV data aggregated from STAGING trade records.

| Column | Description |
|---|---|
| market_code | Market identifier |
| candle_time | 1-minute candle start time |
| open | First trade price |
| high | Highest trade price |
| low | Lowest trade price |
| close | Last trade price |
| volume | Total traded volume |
| trade_count | Number of trades; NULL when unknown |
| created_at | Record creation timestamp |
| updated_at | Last update timestamp |

Primary Key: (market_code, candle_time)

#### mart_crypto_ohlcv_5m

Stores 5-minute OHLCV data aggregated from 1-minute MART records.

| Column | Description |
|---|---|
| market_code | Market identifier |
| candle_time | 5-minute candle start time |
| open | First 1-minute candle opening price |
| high | Highest price across 1-minute candles |
| low | Lowest price across 1-minute candles |
| close | Last 1-minute candle closing price |
| volume | Sum of 1-minute traded volume |
| trade_count | Sum of available 1-minute trade counts |
| created_at | Record creation timestamp |
| updated_at | Last update timestamp |

Primary Key: (market_code, candle_time)

#### etl_watermark

Tracks the latest collection timestamp processed by each pipeline and market.

| Column | Description |
|---|---|
| pipeline_name | Pipeline identifier |
| market_code | Market identifier |
| last_collected_at | Latest processed collection timestamp |
| updated_at | Last watermark update timestamp |

Primary Key: (pipeline_name, market_code)

### 2.4 Correction Log

#### candle_correction_log

Records differences detected when REST candle data is reconciled with MART data.

| Column | Description |
|---|---|
| correction_id | Correction record identifier |
| market_code | Market identifier |
| candle_unit | Candle interval (1 or 5 minutes) |
| candle_time | Candle start time |
| old_open | Previous opening price |
| old_high | Previous highest price |
| old_low | Previous lowest price |
| old_close | Previous closing price |
| old_volume | Previous traded volume |
| new_open | REST opening price |
| new_high | REST highest price |
| new_low | REST lowest price |
| new_close | REST closing price |
| new_volume | REST traded volume |
| correction_reason | Reason for correction |
| corrected_at | Correction timestamp |

Primary Key: correction_id

## 3. Incremental ETL

The main ETL pipeline processes collected trade data incrementally.

1. Check whether RAW trade data exists.
2. Create or retrieve a watermark for each market.
3. Select RAW records collected after the previous watermark.
4. Reprocess a 5-minute overlap window to handle delayed records.
5. Transform trade timestamps into PostgreSQL TIMESTAMPTZ values.
6. Insert records into STAGING using ON CONFLICT DO NOTHING.
7. Update the watermark after successful processing.

The STAGING insert and watermark update are executed in the same
database transaction.

This design provides:

- Incremental processing instead of full-table reloads.
- Duplicate prevention through primary keys and ON CONFLICT.
- Recovery of some delayed records through the overlap window.
- Consistent watermark updates through transaction management.

## 4. OHLCV Aggregation

### 4.1 1-Minute Aggregation

The 1-minute MART is aggregated from STAGING trade records.

- Open: First trade price within the minute.
- High: Maximum trade price.
- Low: Minimum trade price.
- Close: Last trade price within the minute.
- Volume: Sum of trade volumes.
- Trade Count: Number of trade records.

Trade ordering uses trade_datetime and sequential_id.

### 4.2 5-Minute Aggregation

The 5-minute MART is aggregated from the 1-minute MART.

- Open: First 1-minute candle opening price.
- High: Maximum 1-minute high price.
- Low: Minimum 1-minute low price.
- Close: Last 1-minute candle closing price.
- Volume: Sum of 1-minute volumes.
- Trade Count: Sum of available 1-minute trade counts.

The 5-minute candle boundaries are aligned to 5-minute intervals
using PostgreSQL DATE_BIN.

## 5. REST Candle Reconciliation

The REST candle pipeline runs every 10 minutes.

### Processing Flow

1. Collect 1-minute and 5-minute candles from the Upbit REST API.
2. Store the original REST responses in raw_upbit_candle.
3. Trigger the main ETL pipeline.
4. Compare REST candle values with the corresponding MART records.
5. Record detected differences in candle_correction_log.
6. Insert missing candles or update different OHLCV values in MART.

### Correction Rules

- Only completed candles are reconciled.
- Existing MART records are updated when REST OHLCV values differ.
- Missing MART candles are inserted from REST data.
- Existing trade_count values are preserved during OHLCV correction.
- Newly inserted REST-only candles have trade_count set to NULL.
- RAW trade and STAGING trade records are not modified.

The correction process focuses on candle-level OHLCV consistency.
It does not recover missing individual trade events.

## 6. Data Quality and Integrity

The project applies the following data integrity rules:

- Trade records use (market_code, sequential_id) as their primary key.
- Trade prices and volumes must be greater than zero.
- ask_bid must be either BID or ASK.
- OHLCV values must satisfy high/low consistency constraints.
- Candle records use (market_code, candle_time) as their primary key.
- REST corrections are recorded in candle_correction_log.

### Trade Count Limitation

REST candle data provides aggregated volume and price information,
but does not provide the exact number of individual trade events.

Therefore, trade_count is NULL for newly inserted REST-only candles.

PostgreSQL SUM ignores NULL values. As a result, a 5-minute candle
containing both known and unknown 1-minute trade counts may contain
a partial trade count rather than a complete count.

A NULL trade_count must therefore be interpreted as unknown,
not as zero.
