# Upbit Trade Data Dictionary

## 1. Overview

This document describes the trade data collected from
the Upbit WebSocket API and stored in PostgreSQL.

The project collects real-time trade data for:

- KRW-BTC
- KRW-ETH
- KRW-XRP

The raw trade data is stored in `raw_crypto_trade`.

## 2. RAW Trade Table

Table: `raw_crypto_trade`

The following fields are actual columns in PostgreSQL.

| Column | Description | PostgreSQL Type | Nullable |
|---|---|---|---|
| market_code | Cryptocurrency market code | TEXT | NO |
| sequential_id | Unique trade identifier within a market | BIGINT | NO |
| trade_timestamp | Trade timestamp in milliseconds | BIGINT | NO |
| trade_date | Trade date | DATE | NO |
| trade_time | Trade time | TIME | NO |
| trade_price | Trade execution price | NUMERIC(30,12) | NO |
| trade_volume | Trade execution volume | NUMERIC(30,12) | NO |
| ask_bid | Trade side: BID or ASK | VARCHAR(3) | NO |
| raw_payload | Original WebSocket JSON payload | JSONB | NO |
| collected_at | Timestamp when the collector received the data | TIMESTAMPTZ | NO |

## 3. Primary Key and Constraints

**Primary Key**

- `(market_code, sequential_id)`

**Check Constraints**

- `trade_price > 0`
- `trade_volume > 0`
- `ask_bid IN ('BID', 'ASK')`

These constraints prevent invalid trade records
from being stored in the RAW table.

## 4. Original API Payload

The original Upbit WebSocket response is stored
in the `raw_payload` JSONB column.

Examples of source API fields:

| API Field | Description |
|---|---|
| type | Data type |
| code | Market code |
| timestamp | Message timestamp in milliseconds |
| trade_date | Trade date |
| trade_time | Trade time |
| trade_timestamp | Trade timestamp in milliseconds |
| trade_price | Trade execution price |
| trade_volume | Trade execution volume |
| ask_bid | Buy or sell side |
| prev_closing_price | Previous closing price |
| change | Price change status |
| change_price | Price change amount |
| sequential_id | Unique trade identifier |
| best_ask_price | Best ask price |
| best_ask_size | Best ask quantity |
| best_bid_price | Best bid price |
| best_bid_size | Best bid quantity |

**Important**

Not all API fields are separate PostgreSQL columns.

For example:

- API field `code` is mapped to DB column `market_code`.
- `type`, `timestamp`, `prev_closing_price`,
  `change`, `change_price`, and order book fields
  are retained in `raw_payload`.
- The original API response is preserved as JSONB.

## 5. Data Quality Rules

- `market_code` must belong to the subscribed market list.
- `(market_code, sequential_id)` must be unique.
- `trade_price` must be greater than zero.
- `trade_volume` must be greater than zero.
- `ask_bid` must be either `BID` or `ASK`.
- Required RAW columns must not contain NULL values.

## 6. Data Flow

1. The WebSocket collector receives trade events from Upbit.
2. The mapper converts API fields into database columns.
3. The original API response is preserved in `raw_payload`.
4. The repository inserts records into `raw_crypto_trade`.
5. Airflow processes RAW records into STAGING and MART tables.
