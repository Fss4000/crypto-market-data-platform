# Day 11. Pipeline Operation Validation

## 1. Docker Service Health

- Airflow PostgreSQL: healthy
- Crypto PostgreSQL: healthy
- Airflow Scheduler: running
- Airflow Webserver: running

## 2. Airflow Scheduling

DAG: crypto_rest_candle_pipeline

- Schedule: */10 * * * *
- Paused: False
- Scheduled DAG runs: Success 확인

## 3. REST Candle Data Validation

Table: raw_upbit_candle

| Market | Unit | Rows |
|---|---:|---:|
| KRW-BTC | 1m | 112 |
| KRW-BTC | 5m | 71 |
| KRW-ETH | 1m | 113 |
| KRW-ETH | 5m | 71 |
| KRW-XRP | 1m | 113 |
| KRW-XRP | 5m | 71 |

Total rows: 551

### Data Quality

- Invalid price/volume rows: 0
- Invalid OHLC rows: 0

## 4. Airflow Retry Validation

DAG: retry_mechanism_test
Task: fail_once_then_succeed

| Attempt | Result |
|---|---|
| 1 | Intentional RuntimeError |
| 2 | Success |

- Retry delay: 1 minute
- Final task state: SUCCESS

## 5. Validation Summary

- Docker service health: Passed
- REST DAG scheduling: Passed
- Scheduled execution: Passed
- REST data persistence: Passed
- Data quality checks: Passed
- Airflow retry mechanism: Passed

## 6. Limitations

- REST API failure injection was not tested directly on the production REST DAG.
- REST candle data has not yet been reconciled against locally aggregated MART data.
- Dashboard implementation remains pending.
