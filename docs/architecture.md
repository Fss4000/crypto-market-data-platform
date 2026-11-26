# System Architecture

## 1. Overview

This project is a real-time cryptocurrency market data
engineering platform built with Upbit API, Python,
PostgreSQL, Apache Airflow, Docker, and Streamlit.

The platform collects real-time trade data through
the Upbit WebSocket API and candle data through
the Upbit REST API.

Collected data is stored in PostgreSQL and processed
into 1-minute and 5-minute OHLCV MART tables.

REST candle data is also used to reconcile
the MART data periodically.

## 2. Architecture Diagram

```text
                  Upbit Exchange
                  /            \
                 /              \
        WebSocket API          REST API
              |                   |
              v                   v
       WebSocket Collector   REST Collector
          (Python)              (Python)
              |                   |
              v                   v
       raw_crypto_trade      raw_upbit_candle
              |                   |
              |                   |
              v                   |
        Apache Airflow             |
              |                   |
              v                   |
        STAGING Layer              |
              |                   |
              v                   |
        1-minute MART              |
              |                   |
              v                   |
        5-minute MART              |
              |                   |
              +---------+---------+
                        |
                        v
                REST Reconciliation
                        |
                        v
                 MART Correction
                        |
                        v
                  Streamlit
                   Dashboard

```

## 3. Main Components

### 3.1 Data Collection

**WebSocket Collector**

- File: `src/collector/upbit_ws.py`
- Receives real-time trade events from Upbit.
- Collects KRW-BTC, KRW-ETH, and KRW-XRP.
- Maps API responses into database records.
- Saves trade data into `raw_crypto_trade`.
- Retries database writes with exponential backoff.

**REST Collector**

- File: `src/collector/upbit_rest.py`
- Retrieves 1-minute and 5-minute candle data.
- Collects data for KRW-BTC, KRW-ETH, and KRW-XRP.
- Stores source data in `raw_upbit_candle`.
- Uses REST data to reconcile MART OHLCV values.

### 3.2 Database Layer

**PostgreSQL**

PostgreSQL stores raw, staging, and mart data.

Main tables:

- `raw_crypto_trade`
- `stg_crypto_trade`
- `etl_watermark`
- `mart_crypto_ohlcv_1m`
- `mart_crypto_ohlcv_5m`
- `raw_upbit_candle`
- `candle_correction_log`

**Python Database Modules**

- `src/db/connection.py`: Database connection management.
- `src/db/mapper.py`: API data mapping.
- `src/db/repository.py`: Trade data persistence.
- `src/db/candle_repository.py`: REST candle persistence.

### 3.3 ETL Orchestration

**Apache Airflow**

Airflow runs the scheduled and task-based ETL workflows.

Main DAGs:

- `crypto_pipeline_test`
  - Checks RAW data.
  - Loads data into STAGING.
  - Validates STAGING data.
  - Builds 1-minute and 5-minute MART tables.

- `crypto_rest_candle_pipeline`
  - Collects REST candle data every 10 minutes.
  - Triggers the main ETL DAG.
  - Waits for the main ETL to complete.
  - Reconciles MART data using REST candles.

### 3.4 Dashboard

**Streamlit**

- File: `dashboard/app.py`
- Reads processed market data from PostgreSQL.
- Displays cryptocurrency market data and OHLCV information.

## 4. Infrastructure

The project uses Docker Compose to manage its services.

- `docker-compose.yml`: Main PostgreSQL service.
- `docker-compose.airflow.yml`: Airflow services and Airflow metadata database.
- `Dockerfile.airflow`: Custom Airflow image configuration.

The project uses separate PostgreSQL services
for application data and Airflow metadata.

Airflow DAGs, SQL files, and project source code
are mounted into the Airflow container.

## 5. Data Flow

1. WebSocket trade events are collected and stored in RAW.
2. REST candle data is collected and stored separately in RAW.
3. Airflow incrementally loads trade records into STAGING.
4. The main ETL generates 1-minute MART data.
5. The 5-minute MART is aggregated from 1-minute MART data.
6. REST candle data is compared with completed MART candles.
7. Differences and newly discovered candles are recorded
   in `candle_correction_log`.
8. MART OHLCV values are inserted or updated.
9. Streamlit reads the processed MART data.

## 6. Reliability and Limitations

- Database write failures in the WebSocket collector
  are handled with retry logic.
- Airflow tasks use retry policies.
- Watermarks support incremental ETL processing.
- Database primary keys and conflict handling
  prevent duplicate trade and MART records.
- REST reconciliation corrects candle-level OHLCV values.

The WebSocket collector does not use a durable message queue.
Therefore, prolonged connection or database failures
may result in missing trade events.

REST reconciliation does not recover individual trade records.
It only corrects candle-level OHLCV data.
