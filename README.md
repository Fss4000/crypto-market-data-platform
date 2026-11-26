# Real-Time Crypto Market Data Engineering Platform

An end-to-end cryptocurrency market data engineering platform built with the Upbit API, Python, PostgreSQL, Apache Airflow, Docker, and Streamlit.

This project collects real-time cryptocurrency trade events through the Upbit WebSocket API and periodically retrieves candle data through the REST API. The collected data is stored in PostgreSQL, processed through an Airflow-managed ETL pipeline, and transformed into 1-minute and 5-minute OHLCV marts.

REST candle data is also used to reconcile MART data, helping correct missing or inconsistent candle values.

## 1. Architecture

The platform consists of two data collection pipelines and an ETL workflow.

### System Architecture

```text
                         Upbit Exchange
                         /             \
                        /               \
               WebSocket API          REST API
                      |                  |
                      v                  v
              WebSocket Collector   REST Collector
                      |                  |
                      v                  v
              raw_crypto_trade     raw_upbit_candle
                      |                  |
                      |                  |
                      v                  v
                 PostgreSQL Database
                      |
                      v
                 Apache Airflow
                      |
                      v
                stg_crypto_trade
                      |
                      v
               mart_crypto_ohlcv_1m
                      |
                      v
               mart_crypto_ohlcv_5m
                      |
                      v
                Streamlit Dashboard

        REST Reconciliation:
        raw_upbit_candle -> MART correction
```

### Main Components

| Component | Responsibility |
|---|---|
| WebSocket Collector | Collects real-time trade events |
| REST Collector | Retrieves 1-minute and 5-minute candle data |
| PostgreSQL | Stores RAW, STAGING, MART, and control data |
| Apache Airflow | Schedules and orchestrates ETL workflows |
| REST Reconciliation | Corrects MART candle data using REST data |
| Streamlit | Visualizes processed market data |

### Data Flow

1. WebSocket and REST collectors retrieve market data from Upbit.
2. Raw trade events and REST candle data are stored in PostgreSQL.
3. Airflow processes trade data from RAW to STAGING.
4. STAGING trade data is aggregated into 1-minute OHLCV MART data.
5. The 1-minute MART data is aggregated into 5-minute MART data.
6. REST candle data is used to reconcile completed MART candles.
7. Streamlit reads MART data and displays market charts.

## 2. Technology Stack

| Category | Technology |
|---|---|
| Programming Language | Python 3.10 |
| Data Source | Upbit WebSocket API, REST API |
| Database | PostgreSQL 16 |
| Data Processing | Python, SQL |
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
- Uses market code and sequential ID as the trade record key.
- Implements database write retries with exponential backoff.

### 3.2 REST Candle Collection

- Collects 1-minute and 5-minute candle data through the Upbit REST API.
- Stores original REST responses in `raw_upbit_candle`.
- Runs periodically every 10 minutes through Airflow.
- Collects candle data for the supported KRW markets.

### 3.3 Incremental ETL Pipeline

- Transforms RAW trade data into STAGING data.
- Uses per-market watermarks to track processing progress.
- Applies a 5-minute overlap when reading previously collected data.
- Uses conflict handling to prevent duplicate trade records.
- Aggregates trade data into 1-minute OHLCV MART data.
- Aggregates 1-minute MART data into 5-minute OHLCV MART data.

### 3.4 REST-Based Data Reconciliation

- Compares completed MART candles with Upbit REST candle data.
- Inserts missing candles into MART tables.
- Updates OHLCV values when differences are detected.
- Records correction details in `candle_correction_log`.
- Preserves existing trade counts when correcting candle values.

### 3.5 Workflow Orchestration

- Uses Apache Airflow to manage ETL workflows.
- Separates the main ETL pipeline from the REST candle collection pipeline.
- Configures task retries and retry delays.
- Triggers the main ETL pipeline after REST candle collection.

### 3.6 Data Visualization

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
│   └── crypto_rest_candle_pipeline.py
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
│   ├── staging SQL files
│   └── mart SQL files
│
├── src/
│   ├── collector/
│   │   ├── upbit_ws.py
│   │   └── upbit_rest.py
│   │
│   └── db/
│       └── connection.py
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
| `sql/` | SQL scripts for table creation and ETL processing |
| `src/collector/` | WebSocket and REST data collectors |
| `src/db/` | Database connection configuration |
| `docker-compose.yml` | PostgreSQL service configuration |
| `docker-compose.airflow.yml` | Airflow services configuration |
| `Dockerfile.airflow` | Custom Airflow image definition |
| `requirements.txt` | Python dependencies |
| `.env.example` | Example environment variables |


## 5. Run the Platform

### 5.1 Environment Configuration

Create a `.env` file in the project root based on `.env.example`.

Configure the following environment variables:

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

Check whether all containers are running.

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
```

### 5.4 Access the Services

| Service | URL | Description |
|---|---|---|
| Airflow | http://localhost:8081 | ETL workflow orchestration |
| Streamlit | http://localhost:8501 | Crypto market dashboard |
| PostgreSQL | localhost:5432 | Market data storage |

### 5.5 View Container Logs

Check logs for individual services.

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

### 5.6 Restart Services

Restart all services.

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

### 5.7 Stop Docker Services

Stop and remove containers and networks.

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
| CONTROL | `etl_watermark` | Tracks ETL processing progress |
| LOG | `candle_correction_log` | Records REST-based candle corrections |

### Data Processing Flow

```text
RAW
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
- Watermarks are maintained separately for each market.
- A 5-minute overlap is applied during incremental STAGING processing.
- REST reconciliation only processes completed candles.
- REST-created candles may have a NULL `trade_count` because individual trade events are not available from the candle API.

## 7. Limitations

- The WebSocket collector depends on a stable network connection.
- Trade events received during a prolonged database outage may be lost.
- REST candle data can correct OHLCV values but cannot reconstruct individual trade events.
- The `trade_count` value is NULL for candles created only from REST data because individual trade counts are unavailable.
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
- Improve WebSocket reconnection and data recovery mechanisms.
- Add automated data quality monitoring and alerting.
- Extend the dashboard with additional market indicators and analysis.
- Improve deployment automation and CI/CD integration.
