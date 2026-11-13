from sqlalchemy import text

from src.db.connection import engine


def save_trade(data):
    """
    Upbit 거래 데이터를 PostgreSQL RAW 테이블에 저장
    """

    query = text("""
        INSERT INTO raw_crypto_trade (
            market_code,
            sequential_id,
            trade_timestamp,
            trade_date,
            trade_time,
            trade_price,
            trade_volume,
            ask_bid,
            raw_payload,
            collected_at
        )
        VALUES (
            :market_code,
            :sequential_id,
            :trade_timestamp,
            :trade_date,
            :trade_time,
            :trade_price,
            :trade_volume,
            :ask_bid,
            CAST(:raw_payload AS JSONB),
            :collected_at
        )
        ON CONFLICT (market_code, sequential_id)
        DO NOTHING
    """)

    with engine.begin() as connection:
        result = connection.execute(query, data)

    return result.rowcount