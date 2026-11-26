# Data Pipeline

## 1. Overview

This document describes the data collection, transformation,
orchestration, and reconciliation processes.

The project uses two data collection methods:

- WebSocket: Real-time trade event collection.
- REST API: Periodic 1-minute and 5-minute candle collection.

Apache Airflow orchestrates the batch ETL and REST reconciliation
processes.

## 2. Data Collection

### 2.1 WebSocket Trade Collector

File: `src/collector/upbit_ws.py`

The WebSocket collector receives real-time trade events
from the Upbit WebSocket API.

**Configuration**

- Markets: KRW-BTC, KRW-ETH, KRW-XRP
- Channel: trade
- Real-time only: true

**Processing Flow**

1. Connect to the Upbit WebSocket endpoint.
2. Subscribe to the configured markets.
3. Receive trade messages asynchronously.
4. Parse JSON messages.
5. Add the UTC collection timestamp.
6. Transform messages using `map_trade_data()`.
7. Insert trade records into `raw_crypto_trade`.

**Error Handling**

- Reconnect after WebSocket connection errors.
- Wait 3 seconds before reconnecting.
- Retry database writes using exponential backoff.
- Retry delay starts at 1 second and is capped at 30 seconds.
- Duplicate trade records are ignored using database conflict handling.

The collector waits for the current database write to succeed
before processing the next received message.

This implementation does not use a durable message queue.
Therefore, it does not guarantee zero data loss during prolonged
database or network failures.

### 2.2 REST Candle Collector

File: `src/collector/upbit_rest.py`

The REST collector periodically retrieves aggregated candle data
from the Upbit REST API.

**Configuration**

- Markets: KRW-BTC, KRW-ETH, KRW-XRP
- Candle intervals: 1 minute and 5 minutes
- Requested count: 30 candles per market and interval

**Processing Flow**

1. Request candle data from the Upbit REST API.
2. Convert API responses into database records.
3. Preserve decimal precision using Python Decimal.
4. Store the original API response as JSON.
5. Add the UTC collection timestamp.
6. Save records into `raw_upbit_candle`.

The collector uses aiohttp for asynchronous HTTP requests.

Collection failures are recorded and raised after all configured
market and interval combinations have been processed.

## 3. Airflow Orchestration

Apache Airflow manages the scheduled ETL and REST reconciliation
workflows.

### 3.1 Main ETL DAG

DAG ID: `crypto_pipeline_test`

Schedule: Triggered by the REST pipeline.

**Task Flow**

1. `check_raw_data`
   - Check whether RAW trade data exists.
   - Stop the pipeline if the RAW table is empty.

2. `load_staging`
   - Process trade records incrementally using market-level watermarks.
   - Reprocess a 5-minute overlap window.
   - Convert trade timestamps into TIMESTAMPTZ.
   - Insert records into STAGING with ON CONFLICT DO NOTHING.
   - Update watermarks in the same database transaction.

3. `validate_staging`
   - Validate market code, trade price, trade volume, and trade side.
   - Fail the task if invalid records are found.

4. `load_mart_1m`
   - Execute `sql/06_load_mart_1m.sql`.
   - Aggregate STAGING trade records into 1-minute OHLCV.

5. `load_mart_5m`
   - Execute `sql/08_load_mart_5m.sql`.
   - Aggregate 1-minute MART records into 5-minute OHLCV.

**Task Dependencies**

```text
check_raw_data
      |
      v
load_staging
      |
      v
validate_staging
      |
      v
load_mart_1m
      |
      v
load_mart_5m
```

**Execution Settings**

- Schedule: None
- Catchup: False
- Maximum active runs: 1
- Retries: 2
- Retry delay: 1 minute

### 3.2 REST Candle Pipeline DAG

DAG ID: `crypto_rest_candle_pipeline`

Schedule: Every 10 minutes (`*/10 * * * *`)

**Task Flow**

1. `collect_rest_candles`
   - Run the asynchronous REST candle collector.

2. `trigger_main_etl`
   - Trigger `crypto_pipeline_test`.
   - Wait for the main ETL DAG to complete.
   - Check execution status every 30 seconds.

3. `correct_mart_from_rest`
   - Execute `sql/11_correct_mart_from_rest.sql`.
   - Reconcile MART OHLCV values with REST candle data.
   - Record detected corrections in `candle_correction_log`.

**Task Dependencies**

- `collect_rest_candles` runs first.
- `trigger_main_etl` runs after REST collection.
- `correct_mart_from_rest` runs after the main ETL completes.

**Execution Settings**

- Schedule: Every 10 minutes
- Catchup: False
- Maximum active runs: 1
- Retries: 2
- Retry delay: 1 minute

## 4. Data Processing and Reliability
### 4.1 Incremental Processing

The main ETL pipeline uses `etl_watermark` to track
the last processed collection timestamp for each market.

- The watermark column is `last_collected_at`.
- Watermarks are maintained separately for each market.
- The pipeline reads RAW records from the watermark timestamp
  with a 5-minute overlap.
- The overlap allows recently collected records to be
  reprocessed in case of delayed or incomplete processing.
- STAGING insertion and watermark updates are executed
  within the same database transaction.
- Both operations are committed together.
- If an error occurs, the transaction is rolled back.

### 4.2 Duplicate Prevention

The pipeline uses database primary keys and conflict handling
to prevent duplicate records.

- RAW trades: `(market_code, sequential_id)`
- STAGING trades: `(market_code, sequential_id)`
- 1-minute MART: `(market_code, candle_time)`
- 5-minute MART: `(market_code, candle_time)`

Trade records use `ON CONFLICT DO NOTHING` during insertion.

MART records use `ON CONFLICT DO UPDATE` to refresh
aggregated OHLCV values when the pipeline is rerun.

These mechanisms support idempotent processing in the main ETL pipeline
for repeated executions with the same source data.

### 4.3 REST Candle Reconciliation

The REST reconciliation process compares locally aggregated
MART candles with Upbit REST candle data.

**Processing Logic**

1. Read REST candle records from `raw_upbit_candle`.
2. Process only completed candles.
   - 1-minute candles: at least 1 minute after candle start.
   - 5-minute candles: at least 5 minutes after candle start.
3. Compare REST OHLCV values with existing MART records.
4. Record detected differences in `candle_correction_log`.
5. Insert missing candles or update existing MART OHLCV values.

**Correction Rules**

- REST candle data is used as the reference for OHLCV values.
- Existing `trade_count` values are preserved during updates.
- Newly inserted REST-based candles have `trade_count = NULL`.
- `REST_VALUE_CORRECTION` identifies changed OHLCV values.
- `REST_NEW_CANDLE` identifies candles missing from MART.

The correction process updates candle-level OHLCV data.
It does not recover missing individual trade records.

### 4.4 Transaction and Failure Handling

- STAGING insertion and watermark updates are performed
  within the same database transaction.
- REST correction logs and MART changes are also executed
  within a single database transaction.
- A failed transaction is rolled back.
- Airflow tasks are configured with retry policies.
- WebSocket database writes use exponential backoff,
  starting at 1 second and capped at 30 seconds.
- The WebSocket collector reconnects after connection errors.

The WebSocket collector does not use a durable message queue.
Therefore, prolonged database or network failures may result
in missing trade events.
