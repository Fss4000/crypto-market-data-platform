# Real-Time Crypto Market Data Engineering Platform

An end-to-end cryptocurrency market data engineering platform built with the Upbit API, Python, PostgreSQL, Apache Airflow, Docker, and Streamlit.

This project collects real-time cryptocurrency trade events through the Upbit WebSocket API and periodically retrieves candle data through the REST API. The collected data is stored in PostgreSQL, processed through Airflow-managed ETL workflows, and transformed into 1-minute and 5-minute OHLCV marts.

The platform uses an asynchronous Producer-Queue-Consumer architecture for real-time trade ingestion, providing database write isolation, retry handling, backpressure, and graceful shutdown.

REST candle data is also used to reconcile MART data by inserting missing candles and correcting inconsistent OHLCV values.

## 1. Architecture

The platform consists of two data ingestion pipelines and an ETL workflow.

### System Architecture

```text
                              Upbit Exchange
                             /              \
                            /                \
                   WebSocket API            REST API
                          |                    |
                          v                    v
                  WebSocket Producer     REST Collector
                          |                    |
                          v                    v
                   asyncio.Queue         raw_upbit_candle
                    (maxsize=10000)             |
                          |                    |
                          v                    |
                     DB Consumer                |
                          |                    |
                          v                    |
                   raw_crypto_trade             |
                          |                    |
                          +---------+----------+
                                    |
                                    v
                                PostgreSQL
                                    |
                                    v
                               Apache Airflow
                                    |
                                    v
                              STAGING Layer
                                    |
                                    v
                           mart_crypto_ohlcv_1m
                                    |
                                    v
                           mart_crypto_ohlcv_5m
                                    |
                                    v
                            Streamlit Dashboard

                    REST Reconciliation
                    raw_upbit_candle
                           |
                           v
                    MART INSERT / UPDATE
                           |
                           v
                 candle_correction_log
```

### Main Components

| Component | Responsibility |
|---|---|
| WebSocket Producer | Receives real-time trade events from Upbit |
| asyncio.Queue | Buffers trade events between the Producer and Consumer |
| DB Consumer | Processes queued events and persists them to PostgreSQL |
| REST Collector | Retrieves 1-minute and 5-minute candle data |
| PostgreSQL | Stores RAW, STAGING, MART, control, and correction-log data |
| Apache Airflow | Schedules and orchestrates ETL workflows |
| REST Reconciliation | Inserts missing MART candles and corrects differing OHLCV values |
| Streamlit | Visualizes processed market data |

### Real-Time Data Flow

1. The WebSocket Producer connects to the Upbit WebSocket API.
2. Incoming trade events are parsed and transformed into the database input format.
3. The Producer places processed events into an asynchronous queue.
4. The DB Consumer retrieves events from the queue and saves them to PostgreSQL.
5. Database write failures trigger automatic retries with exponential backoff.
6. Successfully persisted records become available for downstream ETL processing.

### Batch Data Flow

1. The REST Collector retrieves 1-minute and 5-minute candle data.
2. Original REST responses are stored in `raw_upbit_candle`.
3. Airflow processes trade data from RAW to STAGING.
4. STAGING trade data is aggregated into 1-minute OHLCV MART data.
5. The 1-minute MART data is aggregated into 5-minute MART data.
6. REST candle data is used to insert missing MART candles and correct differing OHLCV values.
7. Streamlit reads MART data and displays market charts.

## 2. Technology Stack

| Category | Technology |
|---|---|
| Programming Language | Python 3.10 |
| Data Source | Upbit WebSocket API, REST API |
| Database | PostgreSQL 16 |
| Data Processing | Python, SQL |
| Asynchronous Processing | asyncio, asyncio.Queue |
| Workflow Orchestration | Apache Airflow 2.10.5 |
| Containerization | Docker, Docker Compose |
| Database Access | SQLAlchemy, psycopg2 |
| HTTP Client | aiohttp |
| WebSocket Client | websockets |
| Data Analysis | pandas |
| Dashboard | Streamlit, Plotly |
| Version Control | Git, GitHub |

## 3. Main Features

### 3.1 Real-Time Trade Collection

- Collects real-time trade events through the Upbit WebSocket API.
- Supports KRW-BTC, KRW-ETH, and KRW-XRP markets.
- Stores original API payloads in PostgreSQL JSONB.
- Uses `(market_code, sequential_id)` as the trade record key.
- Separates WebSocket data reception from database persistence.
- Implements database write retries with exponential backoff.
- Implements WebSocket reconnection after connection failures.

### 3.2 Asynchronous Queue Processing

- Uses `asyncio.Queue` to decouple data ingestion from database writes.
- Configures a maximum queue capacity of 10,000 events.
- Allows the Producer to continue receiving data while the Consumer processes database writes.
- Applies backpressure when the queue reaches its capacity.
- Uses a separate asynchronous DB Worker to process queued events.
- Tracks queue completion using `queue.task_done()` and `queue.join()`.

### 3.3 Fault Tolerance and Graceful Shutdown

- Retries database write failures with exponential backoff.
- Increases retry intervals from 1 second up to a maximum of 30 seconds.
- Keeps unprocessed events in the in-memory queue while database writes are being retried.
- Detects Ctrl+C and signals the Producer to stop receiving new data.
- Closes the WebSocket connection before draining the queue.
- Waits for queued events to finish processing.
- Sends a sentinel value (`None`) to terminate the DB Worker gracefully.

### 3.4 REST Candle Collection

- Collects 1-minute and 5-minute candle data through the Upbit REST API.
- Stores original REST responses in `raw_upbit_candle`.
- Runs periodically every 10 minutes through Airflow.
- Collects candle data for the supported KRW markets.
- Maintains per-market and per-interval collection progress.

### 3.5 Incremental ETL Pipeline

- Transforms RAW trade data into STAGING data.
- Uses watermarks to track processing progress.
- Applies a 5-minute overlap when reading previously collected data.
- Uses conflict handling to prevent duplicate trade records.
- Aggregates trade data into 1-minute OHLCV MART data.
- Aggregates 1-minute MART data into 5-minute MART data.

### 3.6 REST-Based Data Reconciliation

- Compares MART candles with Upbit REST candle data.
- Inserts missing candles into MART tables.
- Updates OHLCV values when differences are detected.
- Records correction details in `candle_correction_log`.
- Prevents repeated logging of identical correction events during sequential executions.
- Allows REST-created candles to have a NULL `trade_count` because individual trade events are unavailable.

### 3.7 Data Source Tracking

MART tables include a `data_source` column to identify the origin of candle data.

| Value | Meaning |
|---|---|
| `WEBSOCKET` | Candle data aggregated from WebSocket trade events |
| `REST` | Candle data inserted or corrected using the REST candle API |
| `REST, WEBSOCKET` | Aggregated candle data containing both source types |
| `LEGACY` | Historical records whose source is not confirmed |

- WebSocket ETL does not overwrite MART rows identified as `REST`.
- REST candle API responses do not contain individual execution counts.
- Therefore, `trade_count` is NULL for REST-derived candles when the count is unavailable.

### 3.8 Workflow Orchestration

The project separates the main trade ETL workflow from the scheduled REST candle workflow.

| DAG | Schedule | Main task flow |
|---|---|---|
| `crypto_pipeline_test` | Manual (`schedule=None`) | RAW validation → STAGING → validation → 1-minute / 5-minute MART |
| `crypto_rest_candle_pipeline` | Every 10 minutes (`*/10 * * * *`) | REST collection → trigger and wait for main ETL → MART reconciliation |

The REST workflow is configured with `catchup=False` and `max_active_runs=1`. Tasks use retry handling to recover from transient failures.

### 3.9 Data Visualization

- Provides an interactive Streamlit dashboard.
- Displays candlestick charts and trading volume.
- Supports KRW-BTC, KRW-ETH, and KRW-XRP.
- Supports 1-minute and 5-minute intervals.
- Displays recent market data and key candle information.

## 4. Project Structure

```text
crypto-market-data-platform/
│
├── dags/
│   ├── crypto_pipeline_test.py
│   ├── crypto_rest_candle_pipeline.py
│   └── retry_test.py
│
├── dashboard/
│   └── app.py
│
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   ├── pipeline.md
│   ├── data_dictionary.md
│   └── operation_validation.md
│
├── plugins/
│
├── sql/
│   ├── 06_load_mart_1m.sql
│   ├── 08_load_mart_5m.sql
│   └── 11_correct_mart_from_rest.sql
│
├── src/
│   ├── collector/
│   │   ├── upbit_ws.py
│   │   └── upbit_rest.py
│   │
│   └── db/
│       ├── connection.py
│       ├── mapper.py
│       ├── repository.py
│       └── candle_repository.py
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── docker-compose.airflow.yml
├── Dockerfile.airflow
├── requirements.txt
└── README.md
```

### Directory Description

| Directory / File | Responsibility |
|---|---|
| `dags/` | Airflow DAG definitions |
| `dashboard/` | Streamlit dashboard application |
| `docs/` | Project architecture and technical documentation |
| `plugins/` | Airflow plugin directory |
| `sql/` | SQL scripts for MART loading and REST reconciliation |
| `src/collector/` | WebSocket and REST data collectors |
| `src/db/` | Database connection, mapping, and repository logic |
| `docker-compose.yml` | PostgreSQL service configuration |
| `docker-compose.airflow.yml` | Airflow and related services configuration |
| `Dockerfile.airflow` | Custom Airflow image definition |
| `requirements.txt` | Python dependencies |
| `.env.example` | Example environment variables |

## 5. Run the Platform

### 5.1 Environment Configuration

Create a `.env` file in the project root based on `.env.example`.

Configure the required environment variables, including:

- PostgreSQL database credentials
- Airflow metadata database credentials
- Airflow administrator credentials

Do not commit the `.env` file to version control.

### 5.2 Start All Services

Start PostgreSQL, Airflow, and Streamlit using Docker Compose.

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

### 5.3 Check Container Status

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
```

### 5.4 Access the Services

| Service | URL | Description |
|---|---|---|
| Airflow | http://localhost:8081 | ETL workflow orchestration |
| Streamlit | http://localhost:8501 | Crypto market dashboard |
| PostgreSQL | localhost:5432 | Market data storage |

### 5.5 Run the WebSocket Collector

Run the real-time WebSocket collector from the project root.

```bash
python -m src.collector.upbit_ws
```

Press `Ctrl+C` to initiate graceful shutdown.

The collector stops receiving new events, closes the WebSocket connection, drains the remaining queue, and terminates the DB Worker.

### 5.6 View Container Logs

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml logs --tail=100
```

Check Streamlit logs:

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml logs --tail=100 streamlit
```

Check Airflow logs:

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml logs --tail=100 airflow-webserver
```

### 5.7 Restart Services

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

### 5.8 Stop Docker Services

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

This command preserves PostgreSQL data volumes.

**Note:** Do not use `docker compose down -v` unless you intend to delete persistent database volumes.

## 6. Data Model

The platform uses a layered data model to store and process cryptocurrency market data.

### Table Overview

| Layer | Table | Description |
|---|---|---|
| RAW | `raw_crypto_trade` | Stores raw WebSocket trade events |
| RAW | `raw_upbit_candle` | Stores raw REST candle data |
| STAGING | `stg_crypto_trade` | Stores transformed trade data |
| MART | `mart_crypto_ohlcv_1m` | Stores 1-minute OHLCV data |
| MART | `mart_crypto_ohlcv_5m` | Stores 5-minute OHLCV data |
| CONTROL | `etl_watermark` | Tracks ETL and collection progress |
| LOG | `candle_correction_log` | Records REST-based candle corrections |

### Data Processing Flow

```text
RAW Trade Data
      |
      v
   STAGING
      |
      v
1-minute MART
      |
      v
5-minute MART
```

REST candle data is collected separately and used to reconcile the 1-minute and 5-minute MART tables.

### Key Data Processing Rules

- RAW trade records use `(market_code, sequential_id)` as their primary key.
- STAGING uses the same key to prevent duplicate trade records.
- MART tables use `(market_code, candle_time)` as their primary key.
- Watermarks track processing progress for each market and collection pipeline.
- A 5-minute overlap is applied during incremental STAGING processing.
- REST reconciliation processes completed candles.
- REST-created candles may have a NULL `trade_count` because individual trade events are not available from the candle API.
- `data_source` identifies whether MART data originates from WebSocket trades, REST candles, or a combination of sources.

## 7. Reliability, Validation, and Limitations

### Reliability Mechanisms

| Mechanism | Implementation |
|---|---|
| Database retry | Exponential backoff, up to 30 seconds |
| Queue buffering | In-memory `asyncio.Queue`, maximum 10,000 events |
| Backpressure | Producer waits when the queue is full |
| WebSocket recovery | Reconnection after connection errors |
| Graceful shutdown | Ctrl+C event handling and WebSocket cleanup |
| Queue completion | `queue.join()` and `queue.task_done()` |
| Worker termination | Sentinel-based shutdown |
| Correction log deduplication | SQL `NOT EXISTS` checks for identical correction events |

### Validation Results

Validation activities were performed for service health, workflow scheduling, data processing, and failure recovery.

#### WebSocket Database Failure Recovery

- Stopped the Crypto PostgreSQL container while the WebSocket collector was running.
- Verified database connection failures and retry logs.
- Observed exponential retry delays from 1 second up to 30 seconds.
- Restarted PostgreSQL and confirmed that database writes resumed.
- The RAW trade row count increased from 1,129 to 2,234 after the recovery test.

This test validates recovery of database writes after a temporary database outage. It does not prove zero data loss during prolonged failures or unexpected process termination.

#### Airflow Retry Validation

The `retry_mechanism_test` workflow was tested with a task that intentionally fails once and succeeds on retry.

| Attempt | Result |
|---|---|
| 1 | Intentional `RuntimeError` |
| 2 | Success |

Final task state: `SUCCESS`.

#### REST Reconciliation and Correction Log

- Validated insertion of missing REST candles and correction of differing OHLCV values.
- Confirmed that correction details are recorded in `candle_correction_log`.
- Added `NOT EXISTS` checks to prevent identical correction events from being logged repeatedly.
- After a successful DAG run, the duplicate-event query for the newly generated correction records returned zero rows.

The duplicate prevention was validated for sequential DAG executions. The SQL checks do not provide a database-level uniqueness guarantee against concurrent transactions.

#### MART Data Source Validation

Validation snapshot (2026-11-28):

| Candle Type | Data Source | Rows | NULL `trade_count` |
|---|---|---:|---:|
| 1-minute | REST | 8,459 | 8,459 |
| 1-minute | WEBSOCKET | 30 | 0 |
| 5-minute | REST | 2,334 | 2,334 |
| 5-minute | WEBSOCKET | 14 | 0 |

The validation confirmed that REST and WebSocket MART records are classified separately, REST-derived candles have NULL `trade_count` when individual execution counts are unavailable, and REST MART rows are protected from WebSocket ETL overwrites.

These values are validation snapshots, not guaranteed current table counts.

For detailed procedures and results, see [Operation and Validation](docs/operation_validation.md).

### Limitations

- The WebSocket collector uses an in-memory queue rather than a durable message broker.
- Queued events may be lost if the process terminates unexpectedly.
- A prolonged database outage can fill the bounded queue and apply backpressure to the Producer.
- WebSocket disconnections or exchange-side event availability may result in missing trade events.
- REST candle data can correct candle-level OHLCV values but cannot reconstruct individual trade events.
- The `trade_count` value is NULL for candles created only from REST data because individual trade counts are unavailable.
- Correction-log deduplication uses SQL-level checks and is not a concurrency-safe uniqueness constraint.
- The platform currently monitors three markets: KRW-BTC, KRW-ETH, and KRW-XRP.

## 8. Documentation

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | System architecture and component relationships |
| [Data Model](docs/data_model.md) | Database tables and data flow |
| [Pipeline](docs/pipeline.md) | ETL workflow and processing logic |
| [Data Dictionary](docs/data_dictionary.md) | Table columns and data definitions |
| [Operation and Validation](docs/operation_validation.md) | Execution procedures and validation results |

## 9. Future Improvements

- Expand data collection to additional cryptocurrency markets.
- Introduce Kafka as a distributed message broker to replace the in-memory queue.
- Decouple data ingestion and database persistence across independent services.
- Implement persistent event buffering and replay capabilities.
- Improve WebSocket reconnection and trade-event recovery mechanisms.
- Add automated data quality monitoring and alerting.
- Extend the dashboard with additional market indicators and analysis.
- Improve deployment automation and CI/CD integration.
