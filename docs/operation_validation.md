# Pipeline Operation Validation

## 1. Docker Service Health

Validated Docker services:

- Airflow PostgreSQL: healthy
- Crypto PostgreSQL: healthy
- Airflow Scheduler: running
- Airflow Webserver: running

## 2. Airflow Scheduling

DAG: `crypto_rest_candle_pipeline`

- Schedule: `*/10 * * * *`
- Catchup: False
- Maximum active runs: 1
- Retries: 2
- Retry delay: 1 minute
- Scheduled DAG runs: Success

The REST DAG collects candle data, triggers the main ETL DAG,
waits for its completion, and then executes MART reconciliation.

## 3. Data Pipeline Validation

Latest recorded table counts (2026-11-24):

| Table | Rows |
|---|---:|
| raw_crypto_trade | 1,129 |
| stg_crypto_trade | 1,129 |
| mart_crypto_ohlcv_1m | 3,672 |
| mart_crypto_ohlcv_5m | 1,101 |
| raw_upbit_candle | 4,740 |
| candle_correction_log | 6,479 |

These counts represent a validation snapshot,
not guaranteed current table counts.

## 4. REST Candle Reconciliation

REST candle data was collected for:

- KRW-BTC
- KRW-ETH
- KRW-XRP

Intervals:

- 1-minute candles
- 5-minute candles

Validation confirmed that REST candle data was used
to insert missing MART candles and correct differing OHLCV values.

Correction history was recorded in `candle_correction_log`.

REST reconciliation updates candle-level OHLCV values.
It does not recover individual trade records.

## 5. Airflow Retry Validation

DAG: `retry_mechanism_test`

Task: `fail_once_then_succeed`

| Attempt | Result |
|---|---|
| 1 | Intentional RuntimeError |
| 2 | Success |

- Retry delay: 1 minute
- Final task state: SUCCESS

## 6. WebSocket Database Failure Validation

Test procedure:

1. Run the WebSocket collector.
2. Stop the Crypto PostgreSQL container.
3. Observe database connection failures and retry logs.
4. Restart the PostgreSQL container.
5. Verify that the collector resumes database writes.

Observed behavior:

- Database connection failures were detected.
- The collector retried database writes.
- Retry delay increased exponentially from 1 second
  to a maximum of 30 seconds.
- The collector process remained running during the test.
- Database writes resumed after PostgreSQL recovered.
- RAW trade row count increased from 1,129 to 2,234
  after the recovery test.

This test validates database failure detection,
retry behavior, and recovery of database writes.

It does not prove zero data loss during prolonged failures.

## 7. Data Quality Validation

Trade data validation rules:

- `trade_price` must be greater than zero.
- `trade_volume` must be greater than zero.
- `ask_bid` must be either BID or ASK.
- `(market_code, sequential_id)` must be unique.

REST candle validation rules:

- OHLC values must satisfy the candle price constraints.
- Candle volume must not be negative.

## 8. Duplicate Correction Log Validation

A duplicate prevention mechanism was implemented for REST candle correction history.

Validation procedure:

1. Add `NOT EXISTS` conditions to the four correction history INSERT statements.
2. Execute the `crypto_rest_candle_pipeline` DAG.
3. Check correction history records generated during the DAG run.
4. Group records by market, candle interval, candle time, correction reason, and old/new OHLCV values.
5. Check for duplicate events.

Validation results:

- REST DAG execution: SUCCESS
- New correction history records: Successfully inserted
- Duplicate events detected in the validation run: 0
- Existing historical correction records were preserved.

The validation confirms that identical correction events are not repeatedly logged during sequential DAG executions.

The current implementation uses SQL-level `NOT EXISTS` checks. It does not provide a database-level uniqueness guarantee against concurrent transactions.

## 9. Latest MART Data Validation

Validation snapshot (2026-11-28):

| Candle Type | Data Source | Rows | NULL trade_count |
|---|---|---:|---:|
| 1-minute | REST | 8,459 | 8,459 |
| 1-minute | WEBSOCKET | 30 | 0 |
| 5-minute | REST | 2,334 | 2,334 |
| 5-minute | WEBSOCKET | 14 | 0 |

Validation confirmed:

- REST and WebSocket MART records are maintained separately.
- REST-created candles have NULL `trade_count` because individual trade counts are unavailable.
- WebSocket-derived candles retain their trade counts.
- REST MART data is protected from being overwritten by the WebSocket ETL pipeline.

These counts represent a validation snapshot, not guaranteed current table counts.

## 10. Limitations

- The WebSocket collector does not use a durable message queue.
- Prolonged WebSocket disconnections or database failures may result in missing trade events.
- REST reconciliation corrects candle-level OHLCV values only.
- REST reconciliation does not reconstruct missing individual trades.
- Duplicate correction prevention uses `NOT EXISTS` checks and does not guarantee deduplication under concurrent transactions.
