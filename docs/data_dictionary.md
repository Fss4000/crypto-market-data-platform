
# Upbit Trade Data Dictionary

## 1. Source
- Provider: Upbit
- API: WebSocket
- Channel: trade
- Markets: KRW-BTC, KRW-ETH, KRW-XRP

## 2. Trade Data Fields

| Field | Description | PostgreSQL Type |
|---|---|---|
| type | Data type | VARCHAR(20) |
| code | Market code | VARCHAR(20) |
| timestamp | Message timestamp (ms) | BIGINT |
| trade_date | Trade date | DATE |
| trade_time | Trade time | TIME |
| trade_timestamp | Trade timestamp (ms) | BIGINT |
| trade_price | Trade price | NUMERIC(30,12) |
| trade_volume | Trade volume | NUMERIC(30,12) |
| ask_bid | Buy/Sell side | VARCHAR(10) |
| prev_closing_price | Previous closing price | NUMERIC(30,12) |
| change | Price change status | VARCHAR(10) |
| change_price | Price change amount | NUMERIC(30,12) |
| sequential_id | Unique trade identifier | BIGINT |
| best_ask_price | Best ask price | NUMERIC(30,12) |
| best_ask_size | Best ask size | NUMERIC(30,12) |
| best_bid_price | Best bid price | NUMERIC(30,12) |
| best_bid_size | Best bid size | NUMERIC(30,12) |

## 3. Additional Fields

| Field | Description | PostgreSQL Type |
|---|---|---|
| collected_at | Collector receive timestamp | TIMESTAMPTZ |
| raw_payload | Original JSON payload | JSONB |

## 4. Data Quality Rules

- sequential_id must not be duplicated within the same market.
- trade_price must be greater than 0.
- trade_volume must be greater than 0.
- code must belong to the subscribed market list.
- ask_bid must be BID or ASK.
